#!/usr/bin/env bash
#
# End-to-end check of asvalidation's list/map depth reporting.
#
# Starts Aerospike CE 7.2 with file storage, loads lists/maps nested around the
# 64-level limit (plus a few 200,000 levels deep), and checks asvalidation's
# depth counters, deepest level, flagged records, exit code and depth-only mode
# against the classes computed from the stored bytes. Then upgrades the server
# on the same data to 8.0, 8.1, 8.2.0 and 8.2.1, checks that each holds the same
# records, and checks again. On 8.2.0 and 8.2.1 it rewrites every record:
# 8.2.0 rejects exactly the records reported as rejected by the server, and
# 8.2.1 (SERVER-1776) also rejects those too deep only through empty lists/maps.
#
# First, CE 5.7, the oldest server asvalidation supports, loads and checks its
# own data: 6.0 changed the storage format, so the later servers can't read it.
# 5.7 crashes (SIGSEGV) storing a list nested 200,000 levels deep, so it gets
# only the lists/maps nested around the limit.
#
# Needs docker, plus bin/asvalidation and bin/test/gen_cdt (make e2e builds both
# and runs this script).
#
# E2E_EXEC     command prefix to run the binaries with (default: none)
# E2E_NETWORK  docker network to attach the server to instead of publishing
#              port 3000 (default: none)
#
set -euo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"

work=out/e2e
mkdir -p "$work"

# shellcheck source=test/e2e/lib.sh
. test/e2e/lib.sh

# test/e2e/aerospike.conf, plus the memory size servers before 7.0 need.
conf_57=$repo/$work/aerospike-5.7.conf
awk '{ print } /^namespace test \{/ { print "\tmemory-size 1G" }' \
	test/e2e/aerospike.conf >"$conf_57"

# Starts the server, and checks that it's the given version (a prefix of the
# build): start image version [platform] [conf]
start() {
	local image=$1 version=$2 platform=${3:-} conf=${4:-$repo/test/e2e/aerospike.conf}
	local build

	pull_image "$image" "$platform"
	start_server "$image" "$conf" "$platform"
	build=$(docker exec "$name" asinfo -v build)
	echo "server $build up"

	case "$build" in
	"$version".*) ;;
	*) fail "server $build, expected $version" ;;
	esac
}

# Restarts as the given server on the same data, and checks that it holds the
# same records, with the same classes: upgrade image version
upgrade() {
	local before after

	before=$(run bin/test/gen_cdt expect -h "$host" -n test)
	start "$1" "$2"
	after=$(run bin/test/gen_cdt expect -h "$host" -n test)
	[ "$after" = "$before" ] || fail "$2 holds \"$after\", before the upgrade \"$before\""
}

# load [mixed-only]
load() {
	run bin/test/gen_cdt load -h "$host" -n test -d mixed -r 3000

	if [ -z "${1:-}" ]; then
		run bin/test/gen_cdt load -h "$host" -n test -d deep -r 4 --key-offset 1000000
	fi
}

# Prints "deepest over strict_only flagged" from the stored bytes.
expected() {
	run bin/test/gen_cdt expect -h "$host" -n test --digests "$work/expected.digests" |
		awk '{ print $14, $6, $8, $4 }'
}

check_validation() {
	local label=$1 mode=$2
	local exp deepest over strict flagged rc=0

	exp=$(expected)
	read -r deepest over strict flagged <<<"$exp"
	sort -u "$work/expected.digests" >"$work/expected.sorted"

	run bin/asvalidation -h "$host" -n test -o "$work/report.ndjson" -r \
		-m "$work/machine" --fail-on-cdt-depth $mode >"$work/log" 2>&1 || rc=$?

	local got
	got=$(grep "^CDT_DEPTH:" "$work/machine" 2>/dev/null | tail -1 || true)

	echo "$label ${mode:-(full check)}: exit $rc, $got, expected deepest $deepest over $over strict $strict"
	[ "$rc" = 3 ] || { tail -5 "$work/log"; fail "exit code $rc, expected 3"; }
	[ "$got" = "CDT_DEPTH:64:$deepest:$over:$strict" ] || fail "depth summary"

	python3 test/e2e/check_report.py "$work/report.ndjson" --digests |
		sort -u >"$work/got.sorted" || fail "report"

	local missing extra
	missing=$(comm -13 "$work/got.sorted" "$work/expected.sorted" | wc -l | tr -d ' ')
	extra=$(comm -23 "$work/got.sorted" "$work/expected.sorted" | wc -l | tr -d ' ')

	echo "  records: $(wc -l <"$work/got.sorted" | tr -d ' ') written, $flagged expected, $missing missing, $extra extra"
	[ "$missing" = 0 ] && [ "$extra" = 0 ] || fail "flagged records differ"

	# Each depth label has the summary's count.
	local labels n_over n_strict
	labels=$(python3 test/e2e/check_report.py "$work/report.ndjson" --labels)
	n_over=$(echo "$labels" | sed -n 's/ Rejected by server 8.2+$//p')
	n_strict=$(echo "$labels" | sed -n 's/ Only via empty lists\/maps$//p')
	echo "  report: ${n_over:-0} Rejected by server 8.2+, ${n_strict:-0} Only via empty lists/maps"
	[ "${n_over:-0}" = "$over" ] && [ "${n_strict:-0}" = "$strict" ] ||
		fail "report label counts differ from the summary"
	rm -f "$work/machine"
}

check_small_stack() {
	local rc=0

	run sh -c "ulimit -s 1024 && bin/asvalidation -h $host -n test -o $work/report.ndjson -r \
		--fail-on-cdt-depth >$work/log 2>&1" || rc=$?

	echo "$1 with a 1 MiB stack: exit $rc"
	[ "$rc" = 3 ] || fail "exit code $rc with a 1 MiB stack, expected 3"
}

# check version: the full check and the depth-only mode.
check() {
	check_validation "$1" ""
	check_validation "$1" "--cdt-check-depth-only"
}

# Rewrites every record, and checks that the server rejects the records too
# deep for 8.2.0 and, with rejects-strict, those too deep only through empty
# lists/maps: check_rewrite version [rejects-strict]
check_rewrite() {
	local version=$1 rewrite over strict want_strict

	echo "$version rewrite of the stored bytes:"
	rewrite=$(run bin/test/gen_cdt rewrite -h "$host" -n test)
	echo "$rewrite" | sed 's/^/  /'
	read -r _ over strict _ <<<"$(expected)"
	want_strict="strict_only accepted $strict rejected 0"

	if [ "${2:-}" = rejects-strict ]; then
		want_strict="strict_only accepted 0 rejected $strict"
	fi

	echo "$rewrite" | grep -qx "over accepted 0 rejected $over" ||
		fail "$version did not reject exactly the $over records reported as rejected by the server"
	echo "$rewrite" | grep -qx "$want_strict" ||
		fail "$version: expected \"$want_strict\" for the records too deep only through empty lists/maps"
	echo "$rewrite" | grep -qE "^ok accepted [0-9]+ rejected 0$" ||
		fail "$version rejected records it should accept"
	echo "$rewrite" | grep -qx "other_errors 0" || fail "unexpected rewrite errors"
}

new_volume
start "$image_57" 5.7 linux/amd64 "$conf_57"
load mixed-only
check 5.7

new_volume
start "$image_72" 7.2
load
check 7.2

upgrade "$image_80" 8.0
check 8.0

upgrade "$image_81" 8.1
check 8.1
check_small_stack 8.1

upgrade "$image_820" 8.2.0
check 8.2.0
check_small_stack 8.2.0
check_rewrite 8.2.0

upgrade "$image_821" 8.2.1
check 8.2.1
check_rewrite 8.2.1 rejects-strict

if [ "$failures" -ne 0 ]; then
	echo "e2e: $failures failure(s)"
	exit 1
fi

echo "e2e: all checks passed"
