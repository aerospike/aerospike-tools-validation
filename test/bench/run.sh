#!/usr/bin/env bash
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Compares this tree's scan speed with a release's (PRD R34, TOOLS-4738).
#
# Builds the release from a git ref in a temporary worktree, starts Aerospike
# CE 8.1 with a 4 GiB data file, and loads valid records of each shape, one set
# per shape (test/bench/load.c lists them). Then it validates each set with
# the release, with this tree's bin/asvalidation, and with this tree's
# --cdt-check-depth-only, which runs only the walk. Each runs the given number
# of times, in alternating order, after one warm-up scan. Each run is a row of
# out/bench/results.csv, and the medians are printed as a Markdown table.
#
# Records per second come from the server's run time for each scan job
# (query-show), which leaves out each tool's startup and exit, and from the
# wall clock.
#
# test/bench/run.sh [-b ref] [-r rounds] [shape...]
#
#   -b     the release to compare with, a git ref (default: 2.4.0)
#   -r     runs of each binary per shape (default: 5)
#   shape  scalar, lists, maps50, maps500, kmaps500 or mixed (default: all)
#
# Needs docker, CLIENTREPO as for make, bin/asvalidation and
# bin/test/bench_load. make bench builds both and runs this script, with
# BENCH_ARGS as its arguments.
#
set -euo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"

work=out/bench
mkdir -p "$work"

# shellcheck source=test/e2e/lib.sh
. test/e2e/lib.sh

baseline=2.4.0
rounds=5

while getopts b:r: opt; do
	case $opt in
	b) baseline=$OPTARG ;;
	r) rounds=$OPTARG ;;
	*) sed -n '/^# test\/bench\/run.sh/,/^#   shape/p' "$0" >&2; exit 2 ;;
	esac
done

shift $((OPTIND - 1))
shapes=("$@")
[ ${#shapes[@]} != 0 ] || shapes=(scalar lists maps50 maps500 kmaps500 mixed)

# Enough records that the release's scan of each set takes over a second.
records() {
	case $1 in
	scalar | lists) echo 3000000 ;;
	kmaps500) echo 200000 ;;
	maps50 | mixed) echo 100000 ;;
	maps500) echo 20000 ;;
	*) echo "unknown shape $1" >&2; exit 2 ;;
	esac
}

for shape in "${shapes[@]}"; do
	records "$shape" >/dev/null
done

# The release, built as this tree is, against the same C client.
base_bin=$repo/$work/asvalidation-${baseline//\//-}

if [ ! -x "$base_bin" ]; then
	tree=$repo/$work/baseline
	echo "building $baseline"
	git worktree remove --force "$tree" >/dev/null 2>&1 || true
	git worktree add --detach "$tree" "$baseline" >/dev/null 2>&1
	git -C "$tree" submodule --quiet update --init
	make -C "$tree" >"$work/baseline-build.log" 2>&1 ||
		{ tail -20 "$work/baseline-build.log"; exit 1; }
	cp "$tree/bin/asvalidation" "$base_bin"
	git worktree remove --force "$tree"
fi

# test/e2e/aerospike.conf, with room for the data and the server's page cache
# on reads, so the scans after the warm-up read from memory.
conf=$repo/$work/aerospike.conf
awk '/filesize 1G/ { sub(/1G/, "4G"); print; print "\t\tread-page-cache true"; next }
	{ print }' test/e2e/aerospike.conf >"$conf"

new_volume
pull_image "$image_81"
start_server "$image_81" "$conf"
echo "server $(docker exec "$name" asinfo -v build), $baseline against $(git describe --always --dirty)"

for shape in "${shapes[@]}"; do
	run bin/test/bench_load -h "$host" -s "$shape" -n "$(records "$shape")"
done

out=$work/results.csv
echo "shape,variant,round,wall_s,user_s,sys_s,server_ms,server_recs" >"$out"

# The scan job the server finished last for a set: "run-time recs-succeeded".
last_job() {
	docker exec "$name" asinfo -v 'query-show' | tr ';' '\n' |
		python3 -c 'import sys
best = None
for line in sys.stdin:
    kv = dict(p.split("=", 1) for p in line.strip().split(":") if "=" in p)
    if kv.get("set") == sys.argv[1] and kv.get("status", "").startswith("done"):
        t = int(kv["time-since-done"])
        if best is None or t < best[0]:
            best = (t, kv["run-time"], kv["recs-succeeded"])
print(best[1], best[2])' "$1"
}

# Times one validation of a set: time_run shape variant round
time_run() {
	local shape=$1 variant=$2 round=$3 bin=bin/asvalidation opts=() times job
	local TIMEFORMAT='%R %U %S'

	case $variant in
	baseline) bin=$base_bin ;;
	current-depth) opts=(--cdt-check-depth-only) ;;
	esac

	times=$({ time run "$bin" -h "$host" -n test -s "$shape" \
		-o "$work/report.out" -r ${opts[@]+"${opts[@]}"} >/dev/null \
		2>"$work/run.err"; } 2>&1) || { cat "$work/run.err"; exit 1; }
	job=$(last_job "$shape")
	echo "$shape,$variant,$round,${times// /,},${job/ /,}" >>"$out"
}

for shape in "${shapes[@]}"; do
	echo "timing $shape"
	run bin/asvalidation -h "$host" -n test -s "$shape" -o "$work/report.out" -r \
		>/dev/null 2>&1

	for round in $(seq 1 "$rounds"); do
		if [ $((round % 2)) = 1 ]; then
			order=(baseline current current-depth)
		else
			order=(current-depth current baseline)
		fi

		for variant in "${order[@]}"; do
			time_run "$shape" "$variant" "$round"
		done
	done
done

python3 test/bench/summarize.py "$out" "$baseline"
