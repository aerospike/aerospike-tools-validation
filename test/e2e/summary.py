#!/usr/bin/env python3
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Reads asvalidation's standard error, redirected to a file: the banner, then
# JSON status lines and one JSON summary line, as the product specification
# defines them. Checks that form, and prints the summary fields named on the
# command line, joined by colons. Prints each problem and exits with 1 if there
# is one.
#
# summary.py STDERR [--lenient] [--min-status N] [FIELD...]
#
#   FIELD           a dotted path into the summary line, such as vectors.bins,
#                   or paths joined by + for their sum. A path that isn't there
#                   prints "absent".
#   --lenient       allows lines that aren't JSON, such as error log lines
#   --min-status N  expects at least N status lines
#

import argparse
import json
import re
import sys

BANNER = re.compile(r"^validation of .* \(namespace: .*, set: .*, bins: .*\) "
                    r"to .*$")
TIME = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")
STATUS = ["version", "type", "ts", "percent_complete", "records_scanned",
          "records_total", "records_per_second", "records_with_findings",
          "output_bytes", "eta_seconds"]
STATUS_OPTIONAL = {"records_total", "eta_seconds"}
SUMMARY = ["version", "type", "ts", "mode", "records_scanned",
           "records_with_findings", "node_count", "output_bytes", "lists",
           "maps", "depth", "vectors", "language_blobs", "records_requested",
           "records_not_found", "records_changed"]
CDT = ["total", "unfixable", "need_fix", "fixed", "fix_failed", "fix_skipped",
       "reasons"]
DEPTH = ["rejected_by_server", "only_via_empty", "deepest", "fix_skipped"]
VECTORS = ["mode", "bins", "valid", "malformed", "reasons", "fixed",
           "fix_failed", "cdt_bins", "cdt_fixed", "cdt_fix_failed",
           "list_fixes_skipped"]
VECTOR_RULES = ["Short", "Version", "Element type", "No dimensions",
                "Too many dimensions", "Size", "Non-finite"]
RECHECK = ["records_requested", "records_not_found", "records_changed"]
LANGS = ["mode", "bins", "reasons", "fixed", "fix_failed", "cdt_bins",
         "cdt_fixed", "cdt_fix_failed"]
LANGUAGES = ["Java", "C#", "Python", "Ruby", "PHP", "Erlang"]


def _no_constant(name):
    raise ValueError(f"{name} isn't JSON")


def _no_dup_keys(pairs):
    keys = [k for k, _ in pairs]

    if len(keys) != len(set(keys)):
        raise ValueError(f"duplicate keys in {keys}")

    return dict(pairs)


def strict_loads(text):
    """json.loads, refusing NaN, Infinity and duplicate keys."""
    return json.loads(text, parse_constant=_no_constant,
                      object_pairs_hook=_no_dup_keys)


def counts_ok(where, obj, skip, problems):
    """Every count in obj, nested, is an int of 0 or more."""
    for k, v in obj.items():
        if k in skip:
            continue

        if isinstance(v, dict):
            counts_ok(f"{where} {k}", v, skip, problems)
        elif isinstance(v, bool) or not isinstance(v, int) or v < 0:
            problems.append(f"{where}: {k} {v!r} isn't a count")


def keys_in_order(where, obj, want, optional, problems):
    got = list(obj)

    if got != [k for k in want if k in obj] or any(
            k not in obj for k in want if k not in optional):
        problems.append(f"{where}: fields {got}")


def check_status(where, s, problems):
    keys_in_order(where, s, STATUS, STATUS_OPTIONAL, problems)

    if not TIME.match(str(s.get("ts"))):
        problems.append(f"{where}: ts {s.get('ts')!r}")

    if not 0 <= s.get("percent_complete", -1) <= 100:
        problems.append(f"{where}: percent_complete {s.get('percent_complete')}")

    counts_ok(where, s, {"version", "type", "ts"}, problems)


def check_summary(where, s, problems):
    keys_in_order(where, s, SUMMARY, {"language_blobs"} | set(RECHECK),
                  problems)

    if any(k in s for k in RECHECK) and not all(k in s for k in RECHECK):
        problems.append(f"{where}: some of {RECHECK}")

    if not TIME.match(str(s.get("ts"))) or s.get("mode") not in (
            "validate", "fix"):
        problems.append(f"{where}: ts or mode")

    for name in ("lists", "maps"):
        keys_in_order(f"{where} {name}", s.get(name, {}), CDT, set(), problems)

    keys_in_order(f"{where} depth", s.get("depth", {}), DEPTH, set(), problems)
    v = s.get("vectors", {})
    keys_in_order(f"{where} vectors", v, VECTORS, set(), problems)

    if list(v.get("reasons", {})) != VECTOR_RULES:
        problems.append(f"{where}: vector reasons {list(v.get('reasons', {}))}")

    if "language_blobs" in s:
        lb = s["language_blobs"]
        keys_in_order(f"{where} language_blobs", lb, LANGS, set(), problems)

        if list(lb.get("reasons", {})) != LANGUAGES:
            problems.append(f"{where}: languages {list(lb.get('reasons', {}))}")

    counts_ok(where, s, {"version", "type", "ts", "mode"}, problems)


def load(path, lenient=False, min_status=0):
    """Returns the summary line, the status lines, and the problems."""
    problems = []
    statuses = []
    summary = None

    # Split on line feeds only: splitlines() also splits on U+2028, which JSON
    # allows inside strings.
    with open(path, "rb") as f:
        lines = f.read().decode("utf-8").split("\n")

    if lines and lines[-1] == "":
        lines.pop()

    if not lines or not BANNER.match(lines[0]):
        problems.append(f"line 1: not the banner: {lines[:1]}")

    for n, line in enumerate(lines[1:], 2):
        try:
            obj = strict_loads(line)
        except ValueError:
            if not lenient:
                problems.append(f"line {n}: not JSON: {line}")
            continue

        if not isinstance(obj, dict) or obj.get("version") != 1:
            problems.append(f"line {n}: not a version 1 object")
        elif obj.get("type") == "status":
            if summary is not None:
                problems.append(f"line {n}: a status line after the summary")

            check_status(f"line {n}", obj, problems)
            statuses.append(obj)
        elif obj.get("type") == "summary":
            if summary is not None:
                problems.append(f"line {n}: a second summary line")

            check_summary(f"line {n}", obj, problems)
            summary = obj
        else:
            problems.append(f"line {n}: type {obj.get('type')!r}")

    if summary is None:
        problems.append("no summary line")

    if len(statuses) < min_status:
        problems.append(f"{len(statuses)} status lines, expected at least "
                        f"{min_status}")

    return summary, statuses, problems


def field(summary, path):
    total = 0

    for part in path.split("+"):
        v = summary

        for key in part.split("."):
            if not isinstance(v, dict) or key not in v:
                return "absent"

            v = v[key]

        if not isinstance(v, int) or isinstance(v, bool):
            return v

        total += v

    return total


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("stderr")
    ap.add_argument("--lenient", action="store_true")
    ap.add_argument("--min-status", type=int, default=0)
    ap.add_argument("fields", nargs="*")
    # Before Python 3.12, parse_args() can't take fields after an option.
    args = ap.parse_intermixed_args()

    summary, _, problems = load(args.stderr, args.lenient, args.min_status)

    for p in problems[:20]:
        print(f"  standard error: {p}", file=sys.stderr)

    if summary is not None and args.fields:
        print(":".join(str(field(summary, f)) for f in args.fields))

    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
