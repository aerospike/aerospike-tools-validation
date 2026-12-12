#!/usr/bin/env bash
#
# End-to-end check of asvalidation's list/map depth reporting.
#
# Starts Aerospike CE 8.1 with file storage, loads lists/maps nested around the
# 64-level limit (plus a few 200,000 levels deep), and checks asvalidation's
# depth counters, deepest level, flagged records, exit code and depth-only mode
# against the classes computed from the stored bytes. Then restarts the server
# as CE 8.2.0 on the same data, checks again, and rewrites every record to
# confirm that 8.2.0 rejects exactly the records reported as rejected by the
# server. Server 8.2.1+ also rejects the records too deep only through empty
# lists/maps (SERVER-1776), so the rewrite checks assume 8.2.0. Last, it
# restarts as 8.2.1 on the same data and checks again.
#
# Before that, CE 5.7 and 7.2 each load the same data and run the same checks:
# asvalidation supports 5.7 and later, and 7.0 changed the storage format, so
# their data can't move to the later servers. 5.7 crashes (SIGSEGV) storing a
# list nested 200,000 levels deep, so it gets only the lists/maps nested around
# the limit. No CE image of 8.2.1 is published yet; the Enterprise image runs a
# single node with its evaluation feature key.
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

image_57=aerospike/aerospike-server@sha256:8029585b8125f5806f184cc1ab17d421f54976d48c7c66d0250e96a8a346e12c # 5.7.0.32, amd64 only
image_72=aerospike/aerospike-server@sha256:9791a87e85d3d165d938e7961994bf3d28d9dea576eebbc4c60aaf6cac8192af # 7.2.0.23
image_81=aerospike/aerospike-server@sha256:bccce52129fecb2c33d073cc9f699737e81ebbdb5fbf3b639a32c3b2b301bb1b # 8.1.2.5
image_82=aerospike/aerospike-server@sha256:84999457c37800f711b195f562504710f7150d02134bb0c741563168a8105365 # 8.2.0.0
image_821=aerospike/aerospike-server-enterprise@sha256:62ff78b0d89f1a479ddec88361d053c4947ca735566ec98fbd9b682aa4c5eb9d # 8.2.1.0
work=out/e2e
mkdir -p "$work"

# shellcheck source=test/e2e/lib.sh
. test/e2e/lib.sh

# test/e2e/aerospike.conf, plus the memory size servers before 7.0 need.
conf_57=$repo/$work/aerospike-5.7.conf
awk '{ print } /^namespace test \{/ { print "\tmemory-size 1G" }' \
	test/e2e/aerospike.conf >"$conf_57"

# start image [platform] [conf]
start() {
	local image=$1 platform=${2:-} conf=${3:-$repo/test/e2e/aerospike.conf}

	pull_image "$image" "$platform"
	start_server "$image" "$conf" "$platform"
	echo "server $(docker exec "$name" asinfo -v build) up"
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

asb_digests() {
	{ grep "^+ d " "$1" || true; } | cut -c5- |
		python3 -c 'import base64, sys; [print(base64.b64decode(l).hex()) for l in sys.stdin]' |
		sort -u
}

check_validation() {
	local label=$1 mode=$2
	local exp deepest over strict flagged rc=0

	exp=$(expected)
	read -r deepest over strict flagged <<<"$exp"
	sort -u "$work/expected.digests" >"$work/expected.sorted"

	run bin/asvalidation -h "$host" -n test -o "$work/out.asb" -r \
		-m "$work/machine" --fail-on-cdt-depth $mode >"$work/log" 2>&1 || rc=$?

	local got
	got=$(grep "^CDT_DEPTH:" "$work/machine" | tail -1)

	echo "$label ${mode:-(full check)}: exit $rc, $got, expected deepest $deepest over $over strict $strict"
	[ "$rc" = 3 ] || fail "exit code $rc, expected 3"
	[ "$got" = "CDT_DEPTH:64:$deepest:$over:$strict" ] || fail "depth summary"

	asb_digests "$work/out.asb" >"$work/got.sorted"

	local missing extra
	missing=$(comm -13 "$work/got.sorted" "$work/expected.sorted" | wc -l | tr -d ' ')
	extra=$(comm -23 "$work/got.sorted" "$work/expected.sorted" | wc -l | tr -d ' ')

	echo "  records: $(wc -l <"$work/got.sorted" | tr -d ' ') written, $flagged expected, $missing missing, $extra extra"
	[ "$missing" = 0 ] && [ "$extra" = 0 ] || fail "flagged records differ"
	rm -f "$work/machine"
}

check_small_stack() {
	local rc=0

	run sh -c "ulimit -s 1024 && bin/asvalidation -h $host -n test -o $work/out.asb -r \
		--fail-on-cdt-depth >$work/log 2>&1" || rc=$?

	echo "$1 with a 1 MiB stack: exit $rc"
	[ "$rc" = 3 ] || fail "exit code $rc with a 1 MiB stack, expected 3"
}

for server in 5.7 7.2; do
	new_volume

	if [ "$server" = 5.7 ]; then
		start "$image_57" linux/amd64 "$conf_57"
		load mixed-only
	else
		start "$image_72"
		load
	fi
	check_validation "$server" ""
	check_validation "$server" "--cdt-check-depth-only"
done

new_volume
start "$image_81"
load

for server in 8.1 8.2; do
	if [ "$server" = 8.2 ]; then
		start "$image_82"
	fi

	check_validation "$server" ""
	check_validation "$server" "--cdt-check-depth-only"
	check_small_stack "$server"
done

echo "8.2.0 rewrite of the stored bytes:"
rewrite=$(run bin/test/gen_cdt rewrite -h "$host" -n test)
echo "$rewrite" | sed 's/^/  /'

over=$(expected | awk '{ print $2 }')
echo "$rewrite" | grep -qx "over accepted 0 rejected $over" ||
	fail "8.2.0 did not reject exactly the $over records reported as rejected by the server"
echo "$rewrite" | grep -qE "^(ok|strict_only) accepted [0-9]+ rejected 0$" ||
	fail "8.2.0 rejected records it should accept"
[ "$(echo "$rewrite" | grep -cE "^(ok|strict_only) accepted [0-9]+ rejected 0$")" = 2 ] ||
	fail "8.2.0 rejected records it should accept"
echo "$rewrite" | grep -qx "other_errors 0" || fail "unexpected rewrite errors"

start "$image_821"
check_validation 8.2.1 ""
check_validation 8.2.1 "--cdt-check-depth-only"

if [ "$failures" -ne 0 ]; then
	echo "e2e: $failures failure(s)"
	exit 1
fi

echo "e2e: all checks passed"
