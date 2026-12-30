#!/usr/bin/env python3
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Summarizes test/bench/run.sh's results: per shape and variant, the median of
# each run's records per second, by the wall clock and by the server's job
# time, and of its CPU microseconds per record, with this tree's ratio to the
# release. Prints a Markdown table.
#
# summarize.py RESULTS [RELEASE]
#
#   RESULTS  out/bench/results.csv
#   RELEASE  the release's name in the table (default: baseline)
#

import csv
import statistics
import sys
from collections import defaultdict

VARIANTS = ["baseline", "current", "current-depth"]


def wall_rate(r):
    return int(r["server_recs"]) / float(r["wall_s"])


def server_rate(r):
    return int(r["server_recs"]) * 1000 / max(int(r["server_ms"]), 1)


def cpu_us(r):
    return (float(r["user_s"]) + float(r["sys_s"])) * 1e6 / int(r["server_recs"])


def main():
    names = {"baseline": sys.argv[2] if len(sys.argv) > 2 else "baseline",
             "current": "this tree",
             "current-depth": "this tree, --cdt-check-depth-only"}
    rows = defaultdict(list)
    shapes = []

    with open(sys.argv[1]) as f:
        for r in csv.DictReader(f):
            rows[(r["shape"], r["variant"])].append(r)

            if r["shape"] not in shapes:
                shapes.append(r["shape"])

    print("| Shape | Records | Binary | Runs | Wall rec/s | Server rec/s | "
          "CPU µs/rec | Wall vs release | Server vs release | CPU vs release |")
    print("|---|---|---|---|---|---|---|---|---|---|")

    for shape in shapes:
        base = rows.get((shape, "baseline"))

        for variant in VARIANTS:
            runs = rows.get((shape, variant))

            if not runs:
                continue

            stats = [statistics.median(fn(r) for r in runs)
                     for fn in (wall_rate, server_rate, cpu_us)]
            ratios = ["", "", ""]

            if base and variant != "baseline":
                base_stats = [statistics.median(fn(r) for r in base)
                              for fn in (wall_rate, server_rate, cpu_us)]
                ratios = [f"{s / b:.2f}x" if b > 0 else "-"
                          for s, b in zip(stats, base_stats)]

            print(f"| {shape} | {runs[0]['server_recs']} | {names[variant]} | "
                  f"{len(runs)} | {stats[0]:,.0f} | {stats[1]:,.0f} | "
                  f"{stats[2]:.2f} | {' | '.join(ratios)} |")


if __name__ == "__main__":
    main()
