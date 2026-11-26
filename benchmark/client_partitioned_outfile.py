#!/usr/bin/env python3
"""Measure local OUTFILE exports against a running ClickHouse server (Linux)."""

import argparse
import json
import os
from pathlib import Path
import statistics
import tempfile
import time


def measure(client, query):
    start = time.perf_counter()
    pid = os.posix_spawnp(client[0], [*client, "--query", query], os.environ)
    _, status, usage = os.wait4(pid, 0)
    elapsed = time.perf_counter() - start
    if status:
        raise RuntimeError(f"Client exited with status {os.waitstatus_to_exitcode(status)}")
    return elapsed, usage.ru_maxrss


def main():
    # Sixteen 65,536-row blocks with 1,000 interleaved keys approach both limits.
    rows = 16 * 65536
    cases = [
        ("single-file", "0", False),
        ("one-partition", "0", True),
        ("interleaved", "number % 32", True),
        ("skewed", "if(number % 100 = 0, 1 + intDiv(number, 100) % 31, 0)", True),
        ("near-limits", "number % 1000", True),
    ]

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-root", type=Path, default=Path.cwd(), help="directory on the filesystem to measure")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--case", choices=[case[0] for case in cases])
    parser.add_argument("client", nargs=argparse.REMAINDER, help="client command and connection arguments after --")
    args = parser.parse_args()
    client = args.client[1:] if args.client and args.client[0] == "--" else args.client
    if not client or args.repeats < 1:
        parser.error("provide a client command and at least one repeat")

    print("case\tmedian_s\tmedian_rows/s\tmedian_MiB/s\tpeak_RSS_MiB\tparts", flush=True)
    for case, key, partitioned in cases:
        if args.case and case != args.case:
            continue
        durations = []
        rss = []
        counts = []
        sizes = []
        for _ in range(args.repeats):
            with tempfile.TemporaryDirectory(dir=args.output_root.resolve()) as root:
                target = Path(root) / "export"
                sql_path = str(target).replace("\\", "\\\\").replace("'", "\\'")
                clause = " PARTITION BY k" if partitioned else ""
                query = f"""
                    SELECT toUInt64({key}) AS k, number AS n, repeat('a', 64) AS payload
                    FROM numbers({rows})
                    INTO OUTFILE '{sql_path}'{clause} FORMAT TSV
                    SETTINGS max_block_size = 65536, max_threads = 1
                """
                elapsed, peak_rss = measure(client, query)
                durations.append(elapsed)
                rss.append(peak_rss)
                if partitioned:
                    parts = json.loads((target / "manifest.json").read_text())["parts"]
                    if sum(part["rows"] for part in parts) != rows:
                        raise RuntimeError(f"Incomplete result in {case}")
                    sizes.append(sum(part["bytes"] for part in parts))
                    counts.append(len(parts))
                else:
                    sizes.append(target.stat().st_size)
                    counts.append(1)

        throughput = statistics.median(size / elapsed for size, elapsed in zip(sizes, durations)) / (1024**2)
        duration = statistics.median(durations)
        print(f"{case}\t{duration:.3f}\t{rows / duration:.0f}\t{throughput:.2f}\t{max(rss) / 1024:.2f}\t{counts[0]}", flush=True)
        if any(count != counts[0] for count in counts):
            raise RuntimeError(f"Part counts varied across repeats in {case}: {counts}")


if __name__ == "__main__":
    main()
