#!/usr/bin/env python3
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
#              language blob fixes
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
KEY_TYPES = {"integer": int, "float": (int, float), "string": str, "bytes": str}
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
        elif not f["fixable"]:
            problem(where, "a fix result on an unfixable finding")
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
    want = ["version", "detected_at", "namespace", "set", "partition",
            "digest", "user_key", "generation", "bins"]

    if fields != [k for k in want if k in r] or not all(
            k in r for k in want if k not in ("set", "user_key")):
        problem(where, f"fields {fields}")
        return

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


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("report")
    ap.add_argument("--fix", action="store_true")
    ap.add_argument("--data", action="store_true")
    ap.add_argument("--expect")
    ap.add_argument("--keys", action="store_true")
    ap.add_argument("--summary")
    ap.add_argument("--digests", action="store_true")
    ap.add_argument("--labels", action="store_true")
    args = ap.parse_args()

    records = []

    with open(args.report, "rb") as f:
        raw = f.read()

    if raw and not raw.endswith(b"\n"):
        problem("report", "doesn't end in a line feed")

    for n, line in enumerate(raw.decode("utf-8").splitlines(), 1):
        try:
            r = json.loads(line)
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
