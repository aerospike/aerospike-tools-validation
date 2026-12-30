#!/usr/bin/env python3
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Checks an asvalidation findings report: that every line is a record object as
# the product specification defines it, and with --expect, that it reports what
# gen_vector loaded. Prints each problem and exits with 1 if there is one.
#
# check_report.py REPORT [--fix] [--data] [--expect FILE [--keys]]
#                        [--summary STDERR] [--digests] [--labels]
#
#   --fix      a fix run: findings may have a fix result
#   --data     the run used --include-bin-data: every bin has data
#   --expect   gen_vector load's output: FLAGGED, FINDING and DATA lines. The
#              report must hold exactly the flagged records, by user key, and
#              their findings. In a fix run, every fixable finding is fixed.
#   --keys     the run checked map keys, so it reports the "keys" findings
#   --summary  the run's standard error, redirected: each label has as many
#              findings as the summary line counts, and so do the vector and
#              language blob fixed and failed counts and the list/map bins
#              fixed, failed and skipped
#   --partitions SPEC --all-digests FILE
#              a -X run: SPEC is its filter list, FILE gen_cdt expect's
#              --all-digests output. The report must hold exactly the flagged
#              records in SPEC's partitions, and the summary must count every
#              record in them as scanned. A digest filter scans the records
#              of its partition that FILE lists after the digest, since FILE
#              lists the records in scan order.
#   --digests  prints each record's digest
#   --labels   prints how many findings each label has: "<count> <label>"
#

import argparse
import base64
import collections
import json
import re
import sys

import summary as summary_line

TYPES = {"list": {20}, "map": {19}, "vector": {16},
         "language_blob": set(range(7, 13))}
# A float key that isn't finite is written as null.
KEY_TYPES = {"integer": int, "float": (int, float, type(None)), "string": str,
             "bytes": str}
FIXES = {"fixed", "failed", "skipped"}
TIME = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")
DIGEST = re.compile(r"^[0-9a-f]{40}$")

problems = []


def problem(where, what):
    problems.append(f"{where}: {what}")


def check_finding(where, f, fix_run):
    if list(f)[:2] != ["label", "fixable"]:
        problem(where, f"fields {list(f)}")

    if not isinstance(f.get("label"), str) or not isinstance(
            f.get("fixable"), bool):
        problem(where, f"label or fixable {f}")

    if "fix" in f:
        if not fix_run:
            problem(where, "a fix result in a validation run")
        elif f["fix"] not in FIXES:
            problem(where, f"fix {f['fix']!r}")

        if (f["fix"] != "fixed") != ("reason" in f):
            problem(where, f"fix {f['fix']!r} with reason {f.get('reason')!r}")
    elif "reason" in f:
        problem(where, "a reason without a fix")


def check_bin(where, b, fix_run, data):
    want = ["name", "type", "particle_type", "size", "findings"]

    if list(b)[:5] != want or (list(b)[5:] != (["data"] if data else [])):
        problem(where, f"fields {list(b)}")
        return

    if b["particle_type"] not in TYPES.get(b["type"], set()):
        problem(where, f"type {b['type']} with particle type "
                f"{b['particle_type']}")

    if not isinstance(b["size"], int) or b["size"] < 0:
        problem(where, f"size {b['size']!r}")

    if not b["findings"]:
        problem(where, "no findings")

    for f in b["findings"]:
        check_finding(f"{where} {f.get('label')}", f, fix_run)

    if data and len(base64.b64decode(b["data"], validate=True)) != b["size"]:
        problem(where, "data isn't the size")


def check_record(where, r, fix_run, data):
    fields = [k for k in r]
    want = ["version", "detected_at", "namespace", "set", "set_b64",
            "partition", "digest", "user_key", "generation", "bins"]

    if fields != [k for k in want if k in r] or not all(
            k in r for k in want if k not in ("set", "set_b64", "user_key")):
        problem(where, f"fields {fields}")
        return

    if "set_b64" in r:
        try:
            raw = base64.b64decode(r["set_b64"], validate=True)
            raw.decode("utf-8")
            problem(where, f"set_b64 {r['set_b64']!r} is UTF-8")
        except UnicodeDecodeError:
            if "set" not in r:
                problem(where, "set_b64 without set")
        except ValueError:
            problem(where, f"set_b64 {r['set_b64']!r}")

    if r["version"] != 1 or not TIME.match(r["detected_at"]):
        problem(where, f"version {r['version']} or time {r['detected_at']}")

    if not DIGEST.match(r["digest"]):
        problem(where, f"digest {r['digest']}")
    else:
        d = bytes.fromhex(r["digest"])

        if r["partition"] != (d[0] | d[1] << 8) & 0xfff:
            problem(where, f"partition {r['partition']} for the digest")

    if "set" in r and (not isinstance(r["set"], str) or not r["set"]):
        problem(where, f"set {r['set']!r}")

    if "user_key" in r:
        k = r["user_key"]

        if list(k) != ["type", "value"] or not isinstance(
                k["value"], KEY_TYPES.get(k["type"], ())):
            problem(where, f"user key {k}")

    if not isinstance(r["generation"], int) or not r["bins"]:
        problem(where, f"generation {r['generation']!r} or no bins")

    for b in r["bins"]:
        check_bin(f"{where} bin {b.get('name')}", b, fix_run, data)


def key_of(r):
    k = r.get("user_key")

    return str(k["value"]) if k is not None else r["digest"]


def check_expected(records, path, keys, fix_run, data):
    flagged = set()
    want = set()
    want_data = {}

    with open(path) as f:
        for line in f:
            parts = line.rstrip("\n").split(" ", 5)

            if parts[0] == "FLAGGED":
                flagged.add(parts[1])
            elif parts[0] == "FINDING":
                _, key, b, mode, fixable, label = parts

                if mode != "keys" or keys:
                    want.add((key, b, label, fixable == "1"))
            elif parts[0] == "DATA":
                want_data[(parts[1], parts[2])] = parts[3]

    got_keys = [key_of(r) for r in records]

    if sorted(got_keys) != sorted(flagged):
        problem("records", f"{sorted(got_keys)}, expected {sorted(flagged)}")

    got = set()

    for r in records:
        for b in r["bins"]:
            where = f"{key_of(r)} bin {b['name']}"

            for f in b["findings"]:
                got.add((key_of(r), b["name"], f["label"], f["fixable"]))

                if fix_run and f["fixable"] and f.get("fix") != "fixed":
                    problem(where, f"{f['label']}: {f.get('fix')} "
                            f"{f.get('reason', '')}")

            if data and b.get("data") != want_data.get((key_of(r), b["name"])):
                problem(where, "data isn't the bytes as loaded")

    for x in sorted(got - want):
        problem("unexpected finding", x)

    for x in sorted(want - got):
        problem("missing finding", x)


def partition_of(digest):
    return (digest[0] | digest[1] << 8) & 0xfff


def check_partitions(records, spec, all_path, summary_path):
    ranges = set()
    after = []

    for f in spec.split(","):
        if re.fullmatch(r"\d+(-\d+)?", f):
            begin, _, count = f.partition("-")
            ranges.update(range(int(begin), int(begin) + int(count or 1)))
        else:
            after.append(base64.b64decode(f).hex())

    # all.digests lists the records in scan order, which within a partition
    # is the order a digest filter resumes in. So a digest filter scans the
    # records of its partition listed after it.
    lines = []

    with open(all_path) as f:
        for line in f:
            hexd, flag = line.split()
            lines.append((hexd, partition_of(bytes.fromhex(hexd)), flag == "1"))

    scan = set()
    flagged = set()

    for hexd, p, flag in lines:
        if p in ranges:
            scan.add(hexd)

    for d in after:
        p = partition_of(bytes.fromhex(d))
        pos = next((i for i, (h, _, _) in enumerate(lines) if h == d), None)

        if pos is None:
            problem("partitions", f"digest {d} isn't in {all_path}")
            continue

        scan.update(h for h, q, _ in lines[pos + 1:] if q == p)

    flagged = {h for h, _, flag in lines if flag and h in scan}
    got = [r["digest"] for r in records]

    for r in records:
        if r["digest"] not in scan:
            problem("partitions", f"{r['digest']}, in partition "
                    f"{r['partition']}, isn't one {spec} scans")

    if len(got) != len(set(got)):
        problem("partitions", "a record is reported twice")

    if set(got) & scan != flagged:
        problem("partitions", f"{len(flagged - set(got))} flagged records "
                f"missing, {len((set(got) & scan) - flagged)} extra")

    s, _, _ = summary_line.load(summary_path, lenient=True)
    scanned = s["records_scanned"] if s else None

    if scanned != len(scan):
        problem("partitions", f"{scanned} records scanned, {len(scan)} in "
                f"{spec}")

    return len(scan)


def check_summary(records, path):
    s, _, _ = summary_line.load(path, lenient=True)

    if s is None:
        problem("summary", "no summary line")
        return

    findings = [f for r in records for b in r["bins"] for f in b["findings"]]
    got = collections.Counter(f["label"] for f in findings)
    got_fixed = collections.Counter(f["label"] for f in findings
                                    if f.get("fix") == "fixed")
    want = collections.Counter()
    want_fixed = collections.Counter()

    # The lists and maps are counted by their header, the report by particle
    # type, so only their sum is compared.
    for cdt in ("lists", "maps"):
        for label, n in s[cdt]["reasons"].items():
            want[label] += n

    want["Rejected by server 8.2+"] = s["depth"]["rejected_by_server"]
    want["Only via empty lists/maps"] = s["depth"]["only_via_empty"]
    v = s["vectors"]

    for rule, n in v["reasons"].items():
        want[f"Malformed vector: {rule}"] = n

    want["List/Map bins with vector bytes"] = v["cdt_bins"]
    want_fixed["vector bins"] = v["fixed"]
    want_fixed["List/Map bins with vector bytes"] = v["cdt_fixed"]
    got_fixed["vector bins"] = sum(n for label, n in got_fixed.items()
                                   if label.startswith("Malformed vector: "))

    if "language_blobs" in s:
        lb = s["language_blobs"]

        for lang, n in lb["reasons"].items():
            want[f"Language blob: {lang}"] = n

        want["List/Map bins with language blobs"] = lb["cdt_bins"]
        want_fixed["language blob bins"] = lb["fixed"]
        want_fixed["List/Map bins with language blobs"] = lb["cdt_fixed"]
        got_fixed["language blob bins"] = sum(
            n for label, n in got_fixed.items()
            if label.startswith("Language blob: "))

    for label in sorted(set(got) | set(want)):
        if got[label] != want[label]:
            problem("summary", f"{label}: {got[label]} in the report, "
                    f"{want[label]} in the summary")

    for label in sorted(want_fixed):
        if got_fixed[label] != want_fixed[label]:
            problem("summary", f"{label} fixed: {got_fixed[label]} in the "
                    f"report, {want_fixed[label]} in the summary")

    # Fix failed for vectors and language blobs, per finding.
    got_failed = collections.Counter(f["label"] for f in findings
                                     if f.get("fix") == "failed")
    want_failed = {"List/Map bins with vector bytes": v["cdt_fix_failed"]}
    got_failed["vector bins"] = sum(n for label, n in got_failed.items()
                                    if label.startswith("Malformed vector: "))
    want_failed["vector bins"] = v["fix_failed"]

    if "language_blobs" in s:
        lb = s["language_blobs"]
        want_failed["List/Map bins with language blobs"] = lb["cdt_fix_failed"]
        want_failed["language blob bins"] = lb["fix_failed"]
        got_failed["language blob bins"] = sum(
            n for label, n in got_failed.items()
            if label.startswith("Language blob: "))

    for label in sorted(want_failed):
        if got_failed[label] != want_failed[label]:
            problem("summary", f"{label} fix failed: {got_failed[label]} in "
                    f"the report, {want_failed[label]} in the summary")

    # The list/map fix results, per bin: a bin's Order and Padding share one.
    cdt_bins = collections.Counter()

    for r in records:
        for b in r["bins"]:
            fixes = {f.get("fix") for f in b["findings"]
                     if f["label"] in ("Order", "Padding")} - {None}

            if len(fixes) > 1:
                problem("summary", f"{key_of(r)} bin {b['name']}: Order and "
                        f"Padding have different fix results {fixes}")

            for fix in fixes:
                cdt_bins[fix] += 1

    for fix, field in (("fixed", "fixed"), ("failed", "fix_failed"),
                       ("skipped", "fix_skipped")):
        want_n = s["lists"][field] + s["maps"][field]

        if cdt_bins[fix] != want_n:
            problem("summary", f"list/map bins {fix}: {cdt_bins[fix]} in the "
                    f"report, {want_n} in the summary")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("report")
    ap.add_argument("--fix", action="store_true")
    ap.add_argument("--data", action="store_true")
    ap.add_argument("--expect")
    ap.add_argument("--keys", action="store_true")
    ap.add_argument("--summary")
    ap.add_argument("--digests", action="store_true")
    ap.add_argument("--partitions")
    ap.add_argument("--all-digests")
    ap.add_argument("--labels", action="store_true")
    args = ap.parse_args()

    records = []

    with open(args.report, "rb") as f:
        raw = f.read()

    if raw and not raw.endswith(b"\n"):
        problem("report", "doesn't end in a line feed")

    # Split on line feeds only: splitlines() also splits on U+2028, which JSON
    # allows inside strings.
    lines = raw.split(b"\n")

    if lines and lines[-1] == b"":
        lines.pop()

    for n, line in enumerate(lines, 1):
        try:
            r = summary_line.strict_loads(line.decode("utf-8"))
        except ValueError as e:
            problem(f"line {n}", f"not JSON: {e}")
            continue

        if not isinstance(r, dict):
            problem(f"line {n}", "not an object")
            continue

        check_record(f"line {n}", r, args.fix, args.data)
        records.append(r)

    if args.expect:
        check_expected(records, args.expect, args.keys, args.fix, args.data)

    if args.summary:
        check_summary(records, args.summary)

    if args.partitions:
        n = check_partitions(records, args.partitions, args.all_digests,
                             args.summary)
        print(f"{n} records in the partitions", file=sys.stderr)

    if args.digests:
        for r in records:
            print(r["digest"])

    if args.labels:
        counts = collections.Counter(f["label"] for r in records
                                     for b in r["bins"] for f in b["findings"])

        for label, n in sorted(counts.items()):
            print(n, label)

    for p in problems[:20]:
        print(f"  report: {p}", file=sys.stderr)

    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
