#!/usr/bin/env python3
"""Shared CSV parsing, aggregation and Markdown formatting for benchmark scripts."""

import csv
import statistics
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

FIELDS = [
    "language",
    "implementation",
    "messages",
    "trial",
    "throughput_mps",
    "p50_ns",
    "p99_ns",
    "p999_ns",
    "max_ns",
    "errors",
]

INT_FIELDS = {"messages", "trial", "p50_ns", "p99_ns", "p999_ns", "max_ns", "errors"}
FLOAT_FIELDS = {"throughput_mps"}


def repo_root():
    return Path(__file__).resolve().parent.parent


def run_command(command, cwd=None):
    result = subprocess.run(
        [str(part) for part in command],
        cwd=str(cwd) if cwd is not None else None,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    if result.returncode != 0:
        sys.stderr.write("Command failed: " + " ".join(str(p) for p in command) + "\n")
        sys.stderr.write(result.stderr)
        raise SystemExit(result.returncode)
    return result.stdout


def parse_rows(stdout):
    rows = []
    for raw_line in stdout.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("language,"):
            continue
        parts = next(csv.reader([line]))
        if len(parts) != len(FIELDS):
            raise ValueError("Unexpected benchmark CSV row: " + line)
        row = {}
        for field, value in zip(FIELDS, parts):
            if field in INT_FIELDS:
                row[field] = int(value)
            elif field in FLOAT_FIELDS:
                row[field] = float(value)
            else:
                row[field] = value
        rows.append(row)
    return rows


def write_rows_csv(path, rows):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            formatted = dict(row)
            formatted["throughput_mps"] = f"{row['throughput_mps']:.3f}"
            writer.writerow(formatted)


def aggregate(rows):
    grouped = defaultdict(list)
    for row in rows:
        grouped[(row["language"], row["implementation"])].append(row)

    summary = []
    for (language, implementation), group in grouped.items():
        errors = sum(row["errors"] for row in group)

        def median_of(field):
            return statistics.median(row[field] for row in group)

        summary.append(
            {
                "language": language,
                "implementation": implementation,
                "trials": len(group),
                "messages": group[0]["messages"],
                "throughput_mps": median_of("throughput_mps"),
                "p50_ns": median_of("p50_ns"),
                "p99_ns": median_of("p99_ns"),
                "p999_ns": median_of("p999_ns"),
                "max_ns": median_of("max_ns"),
                "errors": errors,
            }
        )

    summary.sort(key=lambda item: item["throughput_mps"], reverse=True)
    return summary


def markdown_table(summary):
    lines = [
        "| Language | Implementation | Trials | Throughput (M msg/s) | p50 queue-residence (µs) | p99 queue-residence (µs) | p99.9 queue-residence (µs) |",
        "|---|---|---:|---:|---:|---:|---:|",
    ]
    for item in summary:
        lines.append(
            "| {language} | {implementation} | {trials} | {throughput:.2f} | "
            "{p50:.2f} | {p99:.2f} | {p999:.2f} |".format(
                language=item["language"],
                implementation=item["implementation"],
                trials=item["trials"],
                throughput=item["throughput_mps"],
                p50=item["p50_ns"] / 1000.0,
                p99=item["p99_ns"] / 1000.0,
                p999=item["p999_ns"] / 1000.0,
            )
        )
    return "\n".join(lines)


HOW_TO_READ = """## How to read these numbers

- **Throughput and latency are separate runs** combined into one row per trial; the throughput column and the latency percentiles in a row do not come from the same execution and are not directly comparable as if they did.
- **Latency here is end-to-end queue-residence time, not per-operation push/pop latency.** The producer stamps `produced_ns` before its `tryPush` retry loop and the consumer stamps after popping, with capacity 1024 and an unthrottled producer. A message's recorded latency therefore includes spin-waiting while the ring is full, queueing behind up to 1,023 earlier messages, and OS scheduling/preemption.
- That definition explains the apparently odd combinations in the table: e.g. unpadded p50 residence of ~87 µs vs padded ~0.6–0.9 µs means the median unpadded message sat in a deep backlog while the padded consumer usually kept up — not that one unpadded operation takes ~87 µs. Likewise p99 residence around 189 µs is backlog plus scheduling on an unpinned host, not a ~189 µs operation.
- It also explains unpadded throughput exceeding padded throughput in these sweeps: a saturated pipeline can complete many messages per second while each message waits a long time, and the two quantities were measured in different runs without CPU pinning, so scheduler placement, frequency scaling, cache state, and background load all vary. The supported claim is that padding sharply reduced median queue residence under saturation on this host; a throughput advantage from padding is **not** established by these numbers.
- All figures are host-specific (unpinned laptop-class CPU, normal desktop session). Rerun on a pinned, isolated host — ideally also with a rate-limited or ping-pong protocol — for per-operation latency or publication-grade absolute numbers.
"""


def write_summary_markdown(path, heading, summary, note=None):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = ["# " + heading, ""]
    if note:
        lines.extend([note, ""])
    lines.append(markdown_table(summary))
    lines.append("")
    lines.append(HOW_TO_READ.rstrip())
    lines.append("")
    path.write_text("\n".join(lines))


def assert_no_errors(summary):
    failed = [
        item
        for item in summary
        if item["errors"] != 0
    ]
    if failed:
        details = ", ".join(
            "{} {}: {}".format(item["language"], item["implementation"], item["errors"])
            for item in failed
        )
        raise SystemExit("Benchmark reported correctness errors: " + details)
