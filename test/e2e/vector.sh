#!/usr/bin/env bash
#
# End-to-end check of asvalidation's vector checks.
#
# Server 8.2.1 refuses to write a malformed particle type 16 (vector) bin, or a
# list/map holding bytes with subtype 16. For each server image below, this
# starts the server with file storage and loads bin/test/gen_vector's data: a
# valid vector per element type, a malformed one per check rule, plain blobs,
# and lists/maps holding vector bytes at several depths. It then checks that:
#
# - The full check, --cdt-check-depth-only and --vector-check-only report the
#   counts the loader expects, in the VECTOR line and the summary, write
#   exactly the flagged records to the output file, with the bin lines
#   asbackup writes, and change nothing. --fail-on-vector exits with code 4,
#   also when the only findings are malformed type-16 bins.
# - --vector-fix fixes every finding it can with one write per record, keeping
#   valid vectors and TTLs, in each of those modes, and a second run reports
#   only what it can't fix. With --fail-on-vector, only that counts.
# - The record check works against the server (gen_vector gencheck): the fix
#   doesn't overwrite a record updated or deleted since it was read, the list
#   fix waits for the vector fix, a refused write is retried with fewer bins,
#   and what the fix can't change counts as fix failed.
# - A run after gencheck reports the vector it left as fix failed, and exit
#   code 3 from --fail-on-cdt-depth takes precedence over 4, also with
#   --vector-check-only, which reports the same depth.
# - A scan the server aborts fails the run (exit code 1), rather than ending it
#   with the counts of the records checked so far. This runs on the first image
#   only, since the exit code comes from the tool, not the server.
#
# Servers before 7.0 have no particle type 16 and refuse it, so on 5.7 only the
# records without one are loaded. Only servers before 7.1 store a map key that
# isn't an integer, string or blob, so only they get a vector map key.
#
# Server 8.2.1 and later refuse to store the data, which is the point: such
# data was stored before the upgrade. Their data is loaded on 8.2.0, and then
# checked and fixed on the later server. The legs that write such data again
# (the reloads, gencheck and the deep list) run on 8.2.0 only. No CE image of
# 8.2.1 is published yet; the Enterprise image runs a single node with its
# evaluation feature key.
#
# Needs docker, plus bin/asvalidation and bin/test/gen_vector (make e2e builds
# both).
#
# VECTOR_IMAGES  "image[,platform]" entries to test, space-separated (default:
#                the 8.2.0, 8.2.1, 8.1.2, 8.0.0, 7.2.0 and 5.7.0 images below)
# E2E_EXEC       command prefix to run the binaries with (default: none)
# E2E_NETWORK    docker network to attach the server to instead of publishing
#                port 3000 (default: none)
#
set -euo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"

# Loads the data for servers that refuse to store it.
image_820=aerospike/aerospike-server@sha256:84999457c37800f711b195f562504710f7150d02134bb0c741563168a8105365 # 8.2.0.0

default_images=(
	"$image_820"
	aerospike/aerospike-server-enterprise@sha256:62ff78b0d89f1a479ddec88361d053c4947ca735566ec98fbd9b682aa4c5eb9d # 8.2.1.0
	aerospike/aerospike-server@sha256:951f971b520a8e5ea1604c84b0282e93c99efe349cd3cd16dd7d6d24c9af51e2 # 8.1.2.6
	aerospike/aerospike-server@sha256:bc0639b623ea750335e7e7740488715ef4216592b0b6c017e13720192e27accd # 8.0.0.21
	aerospike/aerospike-server@sha256:9791a87e85d3d165d938e7961994bf3d28d9dea576eebbc4c60aaf6cac8192af # 7.2.0.23
	"aerospike/aerospike-server@sha256:8029585b8125f5806f184cc1ab17d421f54976d48c7c66d0250e96a8a346e12c,linux/amd64" # 5.7.0.32
)
read -r -a images <<<"${VECTOR_IMAGES:-${default_images[*]}}"

work=out/e2e-vector
mkdir -p "$work"

# shellcheck source=test/e2e/lib.sh
. test/e2e/lib.sh

# test/e2e/aerospike.conf, with nsup set so records can have a TTL, and on
# servers before 7.0, the memory size they need.
write_conf() {
	local conf=$1 major=$2

	awk -v major="$major" '
		{ print }
		/^namespace test \{/ {
			print "\tnsup-period 3600"
			if (major < 7) {
				print "\tmemory-size 1G"
			}
		}' test/e2e/aerospike.conf >"$conf"
}

# Runs asvalidation with the given options, and sets rc, vector (the VECTOR
# machine line), depth (the CDT_DEPTH line) and records (the SUMMARY record
# count).
validate() {
	rc=0
	rm -f "$work/machine"
	run bin/asvalidation -h "$host" -n test -o "$work/out.asb" -r \
		-m "$work/machine" "$@" >"$work/log" 2>&1 || rc=$?
	vector=$(grep "^VECTOR:" "$work/machine" | tail -1 || true)
	depth=$(grep "^CDT_DEPTH:" "$work/machine" | tail -1 || true)
	records=$(grep "^SUMMARY:" "$work/machine" | tail -1 | cut -d: -f2 || true)
}

# The vector summary lines other than the per-rule ones, joined with "|", each
# as its count, the indent, and its label.
vector_summary() {
	sed -n '/\] Vector Mode: /,$p' "$work/log" | sed -E 's/^.*\] +//' |
		grep -E '^(Vector Mode: .*|[0-9]+ +(Vector bins|Valid|Malformed|Fixed|Fix failed|List/Map bins with vector bytes|List fixes skipped for vector findings))$' |
		paste -sd '|' -
}

# What vector_summary should print for the loaded data: want_summary mode
# fixed fix_failed list_map_fixed list_map_fix_failed [list_fixes_skipped]
want_summary() {
	printf 'Vector Mode: %s|%s Vector bins|%s   Valid|%s   Malformed|%s     Fixed|%s     Fix failed|%s List/Map bins with vector bytes|%s   Fixed|%s   Fix failed' \
		"$1" "$bins" "$valid" "$malformed" "$2" "$3" "$cdt" "$4" "$5"
	[ -z "${6:-}" ] || printf '|%s List fixes skipped for vector findings' "$6"
}

check_summary() {
	local label=$1 want
	shift
	want=$(want_summary "$@")

	[ "$(vector_summary)" = "$want" ] ||
		fail "$label: summary \"$(vector_summary)\", expected \"$want\""
}

# The count on each malformed vector line of the summary, in order.
rule_counts() {
	local rule

	for rule in "Short" "Version" "Element type" "No dimensions" \
			"Too many dimensions" "Size" "Non-finite"; do
		sed -nE "s/.*\] +([0-9]+)     $rule\$/\1/p" "$work/log"
	done | tr '\n' ' ' | sed 's/ $//'
}

flagged_keys() {
	{ grep "^+ k S " "$work/out.asb" || true; } | awk '{ print $NF }' | sort
}

# The bin lines the loader says the output file holds: type-16 bins written as
# blobs, booleans as Z and HyperLogLogs as Y, as asbackup writes them.
check_bin_lines() {
	local label=$1 line

	while IFS= read -r line; do
		grep -qxF -- "$line" "$work/out.asb" ||
			fail "$label: no output line \"$line\""
	done <<<"$outlines"

	while IFS= read -r line; do
		grep -qF -- "$line" "$work/out.asb" ||
			fail "$label: no output line starting \"$line\""
	done <<<"$outprefixes"
}

# check_mode label keys_checked options...
check_mode() {
	local label=$1 keys=$2
	shift 2

	validate --fail-on-vector "$@"
	echo "  $label: exit $rc, $vector, $records records"
	[ "$rc" = 4 ] || fail "$label: exit code $rc, expected 4"
	[ "$vector" = "VECTOR:$bins:$valid:$malformed:$cdt:0:0" ] ||
		fail "$label: expected VECTOR:$bins:$valid:$malformed:$cdt:0:0"
	[ "$records" = "$flagged" ] || fail "$label: $records records written, expected $flagged"
	[ "$(flagged_keys)" = "$expected_keys" ] || fail "$label: wrong records written"
	[ "$(rule_counts)" = "$rules" ] ||
		fail "$label: malformed vectors by rule $(rule_counts), expected $rules"
	check_summary "$label" validate 0 0 0 0
	check_bin_lines "$label"

	if grep -q "Invalid bytes type" "$work/log"; then
		fail "$label: the output file can't hold a bin type"
	fi

	if grep -q "check-map-keys = True" "$work/log"; then
		[ "$keys" = yes ] || fail "$label: map keys checked"
	else
		[ "$keys" = no ] || fail "$label: map keys not checked"
	fi
}

# Fixes the loaded data with the given options, and checks what's stored.
# fix_leg label options...
fix_leg() {
	local label=$1 want_rc=0 skipped=
	shift

	[ "$unfixable" = 0 ] || want_rc=4

	for opt in "$@"; do
		[ "$opt" != --cdt-fix-ordered-list-unique ] || skipped=0
	done

	validate --vector-fix --fail-on-vector "$@"
	echo "  $label: exit $rc, $vector"
	[ "$rc" = "$want_rc" ] || fail "$label: exit code $rc, expected $want_rc"
	[ "$vector" = "VECTOR:$bins:$valid:$malformed:$cdt:$fixed:$unfixable" ] ||
		fail "$label: expected VECTOR:$bins:$valid:$malformed:$cdt:$fixed:$unfixable"
	check_summary "$label" fix "$malformed" 0 "$((cdt - unfixable))" "$unfixable" $skipped
	run bin/test/gen_vector verify -h "$host" -n test ${opts[@]+"${opts[@]}"} --fixed |
		sed 's/^/  /' || fail "$label: records not fixed as expected"
}

# Loads about 48 MB of flagged records, and aborts the scan on the server
# while --records-per-second keeps it from finishing first.
check_scan_abort() {
	run bin/test/gen_vector bulk -h "$host" -n test -r 800 >/dev/null ||
		{ fail "bulk load"; return; }

	rc=0
	run bin/asvalidation -h "$host" -n test -s vec-bulk -o "$work/out.asb" -r \
		--records-per-second 100 --fail-on-vector >"$work/log" 2>&1 &
	local pid=$!

	sleep 1
	docker exec "$name" asinfo -v 'query-abort-all:' >/dev/null 2>&1 || true
	docker exec "$name" asinfo -v 'scan-abort-all:' >/dev/null 2>&1 || true
	wait "$pid" || rc=$?

	echo "  scan aborted by the server: exit $rc"
	grep -q "AEROSPIKE_ERR_SCAN_ABORTED" "$work/log" ||
		fail "scan abort: the scan finished before the abort"
	[ "$rc" = 1 ] || fail "scan abort: exit code $rc, expected 1"
}

# Runs gen_vector load with the given options. On a server that refuses the
# data, it loads on 8.2.0 and restarts the server, on the same data.
load_data() {
	if [ -z "$load_image" ]; then
		run bin/test/gen_vector load -h "$host" -n test ${opts[@]+"${opts[@]}"} "$@"
		return
	fi

	local rc=0

	start_server "$load_image" "$conf"
	run bin/test/gen_vector load -h "$host" -n test ${opts[@]+"${opts[@]}"} "$@" || rc=$?
	start_server "$image" "$conf" "$platform"
	return "$rc"
}

test_image() {
	local image=$1 platform=$2
	local conf build major minor fixed load_image=

	opts=()
	pull_image "$image" "$platform"
	build=$(docker run --rm ${platform:+--platform "$platform"} --entrypoint asd \
		"$image" --version 2>/dev/null | grep -oE '[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+' | head -1)
	major=${build%%.*}
	minor=${build#*.}
	minor=${minor%%.*}
	conf="$repo/$work/aerospike-$build.conf"
	write_conf "$conf" "$major"

	if [ "$major" -lt 7 ]; then
		opts+=(--no-type16)
	fi

	if [ "$major" -lt 7 ] || { [ "$major" = 7 ] && [ "$minor" = 0 ]; }; then
		opts+=(--any-map-key)
	fi

	# 8.2.1 and later refuse what the loader writes.
	if [ "$(printf '%s\n8.2.1\n' "$build" | sort -V | head -1)" = 8.2.1 ]; then
		load_image=$image_820
		pull_image "$load_image"
	fi

	echo "===== $build${platform:+ ($platform)}${load_image:+, loaded on 8.2.0}"
	new_volume
	start_server "$image" "$conf" "$platform"

	local load
	load=$(load_data) || { echo "$load"; fail "load"; return; }
	echo "$load" | grep "^load:" | sed 's/^/  /'
	read -r _ bins valid malformed cdt flagged unfixable unfixable_recs \
		<<<"$(echo "$load" | grep "^EXPECT ")"
	expected_keys=$(echo "$load" | awk '/^FLAGGED / { print $2 }' | sort)
	rules=$(echo "$load" | sed -n 's/^RULES //p')
	outlines=$(echo "$load" | sed -n 's/^OUTLINE //p')
	outprefixes=$(echo "$load" | sed -n 's/^OUTPREFIX //p')
	echo "  malformed vectors by rule: $rules"

	# Validation finds everything in every mode, and changes nothing.
	check_mode "full check" yes
	check_mode "depth only" yes --cdt-check-depth-only
	check_mode "vector only" no --vector-check-only

	# Malformed type-16 bins alone also exit with code 4.
	if [ "$malformed" != 0 ]; then
		validate --fail-on-vector -B v,ok
		echo "  type-16 bins only: exit $rc, $vector"
		[ "$rc" = 4 ] || fail "type-16 bins only: exit code $rc, expected 4"
		[ "$vector" = "VECTOR:$bins:$valid:$malformed:0:0:0" ] ||
			fail "type-16 bins only: expected VECTOR:$bins:$valid:$malformed:0:0:0"
	fi

	run bin/test/gen_vector verify -h "$host" -n test ${opts[@]+"${opts[@]}"} --unfixed |
		sed 's/^/  /' || fail "validation changed records"

	fixed=$((malformed + cdt - unfixable))
	fix_leg "vector fix" --cdt-fix-ordered-list-unique

	# Only what the fix can't change is left.
	local want_rc=0

	[ "$unfixable" = 0 ] || want_rc=4
	validate --fail-on-vector
	echo "  after the fix: exit $rc, $vector, $records records"
	[ "$rc" = "$want_rc" ] || fail "after the fix: exit code $rc, expected $want_rc"
	[ "$vector" = "VECTOR:$valid:$valid:0:$unfixable:0:0" ] ||
		fail "after the fix: expected VECTOR:$valid:$valid:0:$unfixable:0:0"
	[ "$records" = "$unfixable_recs" ] ||
		fail "after the fix: $records records written, expected $unfixable_recs"

	# The rest writes the data again, which this server refuses.
	if [ -n "$load_image" ]; then
		return
	fi

	# The other modes fix the same, from the data as loaded.
	for mode in --vector-check-only --cdt-check-depth-only; do
		run bin/test/gen_vector load -h "$host" -n test ${opts[@]+"${opts[@]}"} \
			>/dev/null || fail "reload"
		fix_leg "vector fix, $mode" "$mode"
	done

	run bin/test/gen_vector gencheck -h "$host" -n test ${opts[@]+"${opts[@]}"} 2>"$work/gencheck.err" |
		sed 's/^/  /' || { cat "$work/gencheck.err"; fail "gencheck"; }

	# gencheck leaves one vector in an ordered list, which the fix can't
	# change: it counts as fix failed, the record is written, and with
	# --vector-fix exit code 4 counts it.
	local left=$((unfixable + 1))

	validate --vector-fix --fail-on-vector
	echo "  fix after gencheck: exit $rc, $vector, $records records"
	[ "$rc" = 4 ] || fail "fix after gencheck: exit code $rc, expected 4"
	[ "$vector" = "VECTOR:$valid:$valid:0:$left:0:$left" ] ||
		fail "fix after gencheck: expected VECTOR:$valid:$valid:0:$left:0:$left"
	[ "$records" = $((unfixable_recs + 1)) ] ||
		fail "fix after gencheck: $records records written, expected $((unfixable_recs + 1))"
	grep -qE "\] +$left   Fix failed\$" "$work/log" ||
		fail "fix after gencheck: no list/map Fix failed line of $left"

	# A list nested too deep as well: exit code 3 takes precedence over 4.
	# The vector-only mode reports the same depth.
	run bin/test/gen_vector deep -h "$host" -n test >/dev/null || fail "deep load"
	validate --fail-on-cdt-depth --fail-on-vector
	echo "  depth and vector findings: exit $rc, $depth"
	[ "$rc" = 3 ] || fail "depth and vector findings: exit code $rc, expected 3"
	local full_depth=$depth

	validate --vector-check-only --fail-on-cdt-depth --fail-on-vector
	echo "  vector only, depth and vector findings: exit $rc, $depth"
	[ "$rc" = 3 ] ||
		fail "vector only, depth and vector findings: exit code $rc, expected 3"
	[ "$depth" = "$full_depth" ] ||
		fail "vector only, depth and vector findings: $depth, expected $full_depth"

	if [ "$image" = "${images[0]%%,*}" ]; then
		check_scan_abort
	fi
}

# Option conflicts are caught before connecting.
for other in --cdt-check-depth-only --cdt-fix-ordered-list-unique; do
	rc=0
	run bin/asvalidation -h 127.0.0.1 -n test -o "$work/out.asb" -r \
		--vector-check-only "$other" >"$work/log" 2>&1 || rc=$?

	if [ "$rc" = 0 ] || ! grep -q "mutually exclusive" "$work/log"; then
		fail "--vector-check-only $other accepted"
	fi
done

for entry in "${images[@]}"; do
	image=${entry%%,*}
	platform=
	[ "$entry" = "$image" ] || platform=${entry#*,}
	test_image "$image" "$platform"
done

if [ "$failures" -ne 0 ]; then
	echo "vector e2e: $failures failure(s)"
	exit 1
fi

echo "vector e2e: all checks passed"
