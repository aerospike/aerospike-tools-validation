#!/usr/bin/env bash
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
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
#   counts the loader expects, in the VECTOR line and the summary, write a
#   report line for exactly the flagged records, with exactly the findings the
#   loader expects, and change nothing. --fail-on-vector exits with code 4,
#   also when the only findings are malformed type-16 bins.
# - --vector-fix fixes every finding it can with one write per record, keeping
#   valid vectors and TTLs, in each of those modes, and a second run reports
#   only what it can't fix. With --fail-on-vector, only that counts. The
#   report marks each fixable finding fixed, and with --include-bin-data holds
#   each bin's bytes as loaded.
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
# Servers before 7.0 have no particle type 16 and refuse it, so on 4.9, 5.7 and
# 6.4 only the records without one are loaded. Likewise, 4.9 has no boolean
# particle type, so it gets no record with a boolean bin. Only servers before 7.1 store a map key that
# isn't an integer, string or blob, so only they get a vector map key.
#
# Server 8.2.1 and later refuse to store this data. In production, an older
# server stored it before the upgrade, so here 8.1 loads it, including the
# reloads, and the later server checks and fixes it. gencheck and the deep list
# need the server under test to accept writes, so they run only on servers
# before 8.2.1. test/e2e/lib.sh pins the images.
#
# Needs docker, plus bin/asvalidation and bin/test/gen_vector (make e2e builds
# both).
#
# VECTOR_IMAGES  "image[,platform]" entries to test, space-separated (default:
#                the 8.2.1, 8.1, 8.0, 7.2, 6.4, 5.7 and 4.9 images below)
# E2E_EXEC       command prefix to run the binaries with (default: none)
# E2E_NETWORK    docker network to attach the server to instead of publishing
#                port 3000 (default: none)
#
set -euo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"

# shellcheck source=test/e2e/lib.sh
. test/e2e/lib.sh

abort_checked=

# The newest comes first: the scan abort runs on the first image only.
default_images=(
	"$image_821"
	"$image_81"
	"$image_80"
	"$image_72"
	"$image_64"
	"$image_57,linux/amd64"
	"$image_49,linux/amd64"
)
read -r -a images <<<"${VECTOR_IMAGES:-${default_images[*]}}"

work=out/e2e-vector
mkdir -p "$work"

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

# The last run's summary line fields, joined with ":": field path...
field() {
	python3 test/e2e/summary.py "$work/log" --lenient "$@" 2>/dev/null || true
}

# Runs asvalidation with the given options, checks that standard output is
# empty and standard error is the banner and JSON lines, and sets rc, and from
# the summary line:
#   vector  vector bins:valid:malformed:list/map bins:fixed:fix failed, the
#           last two counting both kinds of bin
#   depth   deepest:rejected by server 8.2+:only via empty lists/maps
#   records records with findings
#   lang    language blob bins:list/map bins:fixed:fix failed, likewise
validate() {
	rc=0
	run bin/asvalidation -h "$host" -n test -o "$work/report.ndjson" -r \
		"$@" >"$work/out" 2>"$work/log" || rc=$?
	python3 test/e2e/summary.py "$work/log" || fail "standard error with $*"
	[ ! -s "$work/out" ] || fail "standard output with $* isn't empty"
	vector=$(field vectors.bins vectors.valid vectors.malformed \
		vectors.cdt_bins vectors.fixed+vectors.cdt_fixed \
		vectors.fix_failed+vectors.cdt_fix_failed)
	depth=$(field depth.deepest depth.rejected_by_server depth.only_via_empty)
	records=$(field records_with_findings)
	lang=$(field language_blobs.bins language_blobs.cdt_bins \
		language_blobs.fixed+language_blobs.cdt_fixed \
		language_blobs.fix_failed+language_blobs.cdt_fix_failed)
}

# The summary line's vector counts other than the per-rule ones: mode, bins,
# valid, malformed, fixed, fix failed, list/map bins, their fixed and fix
# failed, and list fixes skipped.
vector_summary() {
	field vectors.mode vectors.bins vectors.valid vectors.malformed \
		vectors.fixed vectors.fix_failed vectors.cdt_bins vectors.cdt_fixed \
		vectors.cdt_fix_failed vectors.list_fixes_skipped
}

# What vector_summary should print for the loaded data: want_summary mode
# fixed fix_failed list_map_fixed list_map_fix_failed [list_fixes_skipped]
want_summary() {
	echo "$1:$bins:$valid:$malformed:$2:$3:$cdt:$4:$5:${6:-0}"
}

check_summary() {
	local label=$1 want
	shift
	want=$(want_summary "$@")

	[ "$(vector_summary)" = "$want" ] ||
		fail "$label: summary \"$(vector_summary)\", expected \"$want\""
}

# The summary line's malformed vector count for each rule, in order.
rule_counts() {
	field "vectors.reasons.Short" "vectors.reasons.Version" \
		"vectors.reasons.Element type" "vectors.reasons.No dimensions" \
		"vectors.reasons.Too many dimensions" "vectors.reasons.Size" \
		"vectors.reasons.Non-finite" | tr ':' ' '
}

# Checks the report against what the loader expects: check_report label
# keys_checked check_report.py-options...
check_report() {
	local label=$1 keys=$2
	shift 2
	[ "$keys" = no ] || set -- "$@" --keys

	python3 test/e2e/check_report.py "$work/report.ndjson" \
		--expect "$work/load.txt" --summary "$work/log" "$@" ||
		fail "$label: report"
}

# check_mode label keys_checked options...
check_mode() {
	local label=$1 keys=$2
	shift 2

	validate --fail-on-vector "$@"
	echo "  $label: exit $rc, $vector, $records records"
	[ "$rc" = 4 ] || fail "$label: exit code $rc, expected 4"
	[ "$vector" = "$bins:$valid:$malformed:$cdt:0:0" ] ||
		fail "$label: expected $bins:$valid:$malformed:$cdt:0:0"
	[ "$records" = "$flagged" ] || fail "$label: $records records written, expected $flagged"
	[ "$(rule_counts)" = "$rules" ] ||
		fail "$label: malformed vectors by rule $(rule_counts), expected $rules"
	check_summary "$label" validate 0 0 0 0
	check_report "$label" "$keys"

	if [ "$(field "lists.reasons.Invalid Keys")" != absent ]; then
		[ "$keys" = yes ] || fail "$label: map keys checked"
	else
		[ "$keys" = no ] || fail "$label: map keys not checked"
	fi
}

# Fixes the loaded data with the given options, and checks what's stored.
# fix_leg label options...
fix_leg() {
	local label=$1 want_rc=0 skipped= keys=yes
	shift

	[ "$unfixable" = 0 ] || want_rc=4

	for opt in "$@"; do
		[ "$opt" != --cdt-fix-ordered-list-unique ] || skipped=0
		[ "$opt" != --vector-check-only ] || keys=no
	done

	validate --vector-fix --fail-on-vector --include-bin-data "$@"
	echo "  $label: exit $rc, $vector"
	[ "$rc" = "$want_rc" ] || fail "$label: exit code $rc, expected $want_rc"
	[ "$vector" = "$bins:$valid:$malformed:$cdt:$fixed:$unfixable" ] ||
		fail "$label: expected $bins:$valid:$malformed:$cdt:$fixed:$unfixable"
	check_summary "$label" fix "$malformed" 0 "$((cdt - unfixable))" "$unfixable" $skipped
	check_report "$label" "$keys" --fix --data
	run bin/test/gen_vector verify -h "$host" -n test ${opts[@]+"${opts[@]}"} --fixed |
		sed 's/^/  /' || fail "$label: records not fixed as expected"
}

# On the first image only, loads about 48 MB of flagged records, and aborts the
# scan on the server while --records-per-second keeps it from finishing first.
check_scan_abort() {
	[ "$image" = "${images[0]%%,*}" ] || return 0

	local opts=(-r 800)
	load_data bulk >/dev/null || { fail "bulk load"; return; }
	abort_checked=yes

	rc=0
	run bin/asvalidation -h "$host" -n test -s vec-bulk -o "$work/report.ndjson" -r \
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

# Language-specific blobs, in set lang: the full check finds them, the
# depth-only and vector-only modes skip them, and --language-blob-fix rewrites
# them as blobs, in one write with --vector-fix.
check_lang() {
	local load lang_bins lang_cdt lang_fixable lang

	load=$(load_data lang) || { echo "$load"; fail "lang load"; return; }
	echo "$load" >"$work/lang.txt"
	read -r _ lang_bins lang_cdt lang_fixable <<<"$(echo "$load" | grep "^LANG ")"

	validate -s lang
	echo "  language blobs: exit $rc, $lang"
	[ "$lang" = "$lang_bins:$lang_cdt:0:0" ] ||
		fail "language blobs: expected $lang_bins:$lang_cdt:0:0"
	python3 test/e2e/check_report.py "$work/report.ndjson" --expect "$work/lang.txt" \
		--keys --summary "$work/log" || fail "language blobs: report"

	# -s takes a list of sets: a scan of lang and vec checks the records of
	# both, and only theirs. Servers before 5.2 have no filter expressions,
	# so there it exits with code 1 and says so.
	local n_lang n_vec n_both
	n_lang=$(field records_scanned)

	if [ "$major" -lt 5 ] || { [ "$major" = 5 ] && [ "$minor" -lt 2 ]; }; then
		rc=0
		run bin/asvalidation -h "$host" -n test -s lang,vec \
			-o "$work/report.ndjson" -r 2>"$work/log" || rc=$?
		echo "  -s lang,vec: exit $rc"
		[ "$rc" = 1 ] || fail "-s lang,vec: exit code $rc, expected 1"
		grep -q -- "-s with more than one set needs Aerospike Database 5.2 or later" \
			"$work/log" || { tail -2 "$work/log"; fail "-s lang,vec: no error that names 5.2"; }
	else
		validate -s vec
		n_vec=$(field records_scanned)
		validate -s lang,vec
		n_both=$(field records_scanned)
		echo "  -s lang,vec: exit $rc, $n_both records, lang $n_lang, vec $n_vec"
		[ -n "$n_both" ] && [ "$n_both" = $((n_lang + n_vec)) ] ||
			fail "-s lang,vec: $n_both records, expected $((n_lang + n_vec))"
		head -1 "$work/log" | grep -q ", set: lang,vec, bins: " ||
			fail "-s lang,vec: the banner doesn't name both sets"
		python3 -c 'import json, sys
sets = {json.loads(line).get("set") for line in open(sys.argv[1])}
sys.exit(not sets or not sets <= {"lang", "vec"})' "$work/report.ndjson" ||
			fail "-s lang,vec: the report has records of other sets, or none"
	fi

	# The vector-only mode skips them, and the summary leaves them out.
	validate -s lang --vector-check-only
	[ "$lang" = "absent:absent:absent:absent" ] ||
		fail "language blobs, vector only: $lang"

	local n_failed=$((lang_bins + lang_cdt - lang_fixable))

	# Each fix option rewrites only its own kind: --vector-fix alone leaves the
	# language blobs, and --language-blob-fix alone the vector bytes.
	validate -s lang --vector-fix
	echo "  vector fix alone: exit $rc, vector $vector, language blobs $lang"
	[ "$(echo "$lang" | cut -d: -f3,4)" = "0:0" ] ||
		fail "vector fix alone: language blob fixes $lang"
	[ "$(echo "$vector" | cut -d: -f5)" -ge 1 ] ||
		fail "vector fix alone: no vector bytes fixed in $vector"

	load_data lang >/dev/null || fail "lang reload"
	validate -s lang --language-blob-fix
	echo "  language blob fix alone: exit $rc, vector $vector, language blobs $lang"
	[ "$(echo "$vector" | cut -d: -f5,6)" = "0:0" ] ||
		fail "language blob fix alone: vector fixes $vector"
	[ "$(echo "$lang" | cut -d: -f3)" -ge 1 ] ||
		fail "language blob fix alone: no language blobs fixed in $lang"

	load_data lang >/dev/null || fail "lang reload"
	validate -s lang --language-blob-fix --vector-fix --include-bin-data
	echo "  language blob fix: exit $rc, $lang"
	[ "$lang" = "$lang_bins:$lang_cdt:$lang_fixable:$n_failed" ] ||
		fail "language blob fix: expected $lang_bins:$lang_cdt:$lang_fixable:$n_failed"
	python3 test/e2e/check_report.py "$work/report.ndjson" --expect "$work/lang.txt" \
		--keys --fix --data --summary "$work/log" || fail "language blob fix: report"
	run bin/test/gen_vector lang-verify -h "$host" -n test ${opts[@]+"${opts[@]}"} --fixed |
		sed 's/^/  /' || fail "language blobs not fixed as expected"

	# A recheck of the fix run's report reads those records again: the ones
	# whose findings weren't all fixed are still flagged, and the ones the
	# fix wrote are at a new generation.
	cp "$work/report.ndjson" "$work/fix.ndjson"
	local left wrote
	left=$(python3 -c 'import json, sys
print(sum(any(f.get("fix") != "fixed" for b in json.loads(l)["bins"]
              for f in b["findings"]) for l in open(sys.argv[1])))' "$work/fix.ndjson")
	wrote=$(python3 -c 'import json, sys
print(sum(any(f.get("fix") == "fixed" for b in json.loads(l)["bins"]
              for f in b["findings"]) for l in open(sys.argv[1])))' "$work/fix.ndjson")
	validate --recheck "$work/fix.ndjson"
	echo "  recheck of the fix report: exit $rc, $records still flagged, $(field records_changed) changed"
	[ "$records" = "$left" ] ||
		fail "recheck of the fix report: $records flagged, expected $left"
	[ "$(field records_changed)" = "$wrote" ] ||
		fail "recheck of the fix report: $(field records_changed) changed, expected $wrote"
}

# Runs gen_vector load, or the given loader. For a server that refuses the
# data, 8.1 loads it, and the server restarts on the same data.
load_data() {
	local rc=0

	[ -z "$load_image" ] || start_server "$load_image" "$conf"
	run bin/test/gen_vector "${1:-load}" -h "$host" -n test ${opts[@]+"${opts[@]}"} || rc=$?
	[ -z "$load_image" ] || start_server "$image" "$conf" "$platform"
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

	if [ "$major" -lt 5 ] || { [ "$major" = 5 ] && [ "$minor" -lt 6 ]; }; then
		opts+=(--no-bool)
	fi

	if [ "$major" -lt 7 ] || { [ "$major" = 7 ] && [ "$minor" = 0 ]; }; then
		opts+=(--any-map-key)
	fi

	# 8.2.1 and later refuse what the loader writes.
	if [ "$(printf '%s\n8.2.1\n' "$build" | sort -V | head -1)" = 8.2.1 ]; then
		load_image=$image_81
		pull_image "$load_image"
	fi

	echo "===== $build${platform:+ ($platform)}${load_image:+, loaded on 8.1}"
	new_volume

	# load_data starts the server that loads the data.
	[ -n "$load_image" ] || start_server "$image" "$conf" "$platform"

	local load
	load=$(load_data) || { echo "$load"; fail "load"; return; }
	echo "$load" >"$work/load.txt"
	echo "$load" | grep "^load:" | sed 's/^/  /'
	read -r _ bins valid malformed cdt flagged unfixable unfixable_recs \
		<<<"$(echo "$load" | grep "^EXPECT ")"
	rules=$(echo "$load" | sed -n 's/^RULES //p')
	echo "  malformed vectors by rule: $rules"

	# Validation finds everything in every mode, and changes nothing.
	check_mode "full check" yes
	check_mode "depth only" yes --cdt-check-depth-only
	check_mode "vector only" no --vector-check-only

	# --fail-on-invalid-keys exits with code 5 on the vector map key, which
	# only servers before 7.1 store, and code 4 from --fail-on-vector takes
	# precedence.
	local want_keys_rc=0

	[[ " ${opts[*]-} " != *" --any-map-key "* ]] || want_keys_rc=5
	validate --fail-on-invalid-keys
	echo "  --fail-on-invalid-keys: exit $rc"
	[ "$rc" = "$want_keys_rc" ] ||
		fail "--fail-on-invalid-keys: exit code $rc, expected $want_keys_rc"

	if [ "$want_keys_rc" = 5 ]; then
		# The list bin [{vector: 1}] alone, in its own partition, exits 5 too.
		local part
		part=$(grep "^LIST_KEY_PARTITION " "$work/load.txt" | awk '{ print $2 }')
		validate -X "$part" --fail-on-invalid-keys
		echo "  list bin's map key alone, -X $part: exit $rc"
		[ "$rc" = 5 ] ||
			fail "list bin's map key, -X $part: exit code $rc, expected 5"

		validate --fail-on-invalid-keys --fail-on-vector
		echo "  --fail-on-invalid-keys --fail-on-vector: exit $rc"
		[ "$rc" = 4 ] ||
			fail "--fail-on-invalid-keys --fail-on-vector: exit code $rc, expected 4"
	fi

	# Malformed type-16 bins alone also exit with code 4.
	if [ "$malformed" != 0 ]; then
		validate --fail-on-vector -B v,ok
		echo "  type-16 bins only: exit $rc, $vector"
		[ "$rc" = 4 ] || fail "type-16 bins only: exit code $rc, expected 4"
		[ "$vector" = "$bins:$valid:$malformed:0:0:0" ] ||
			fail "type-16 bins only: expected $bins:$valid:$malformed:0:0:0"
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
	[ "$vector" = "$valid:$valid:0:$unfixable:0:0" ] ||
		fail "after the fix: expected $valid:$valid:0:$unfixable:0:0"
	[ "$records" = "$unfixable_recs" ] ||
		fail "after the fix: $records records written, expected $unfixable_recs"

	# A fix run with --max-records checks at most that many records, and fixes
	# only those.
	load_data >/dev/null || fail "reload"
	validate --vector-fix --max-records 3
	local checked n_fixed lines reported_fixed

	checked=$(field records_scanned)
	n_fixed=$(echo "$vector" | cut -d: -f5)
	lines=$(wc -l <"$work/report.ndjson" | tr -d ' ')
	reported_fixed=$(python3 -c 'import json, sys
print(sum(f.get("fix") == "fixed" for line in open(sys.argv[1])
          for b in json.loads(line)["bins"] for f in b["findings"]))' \
		"$work/report.ndjson")
	echo "  vector fix, --max-records 3: exit $rc, ${checked:-?} checked, ${n_fixed:-?} fixed, $lines reported"
	[ -n "$checked" ] && [ "$checked" -ge 1 ] && [ "$checked" -le 3 ] ||
		fail "--max-records 3: ${checked:-?} records checked"
	[ "$lines" -le "${checked:-0}" ] ||
		fail "--max-records 3: reported more records than it checked"
	[ "${n_fixed:-?}" = "$reported_fixed" ] ||
		fail "--max-records 3: ${n_fixed:-?} bins fixed, the report says $reported_fixed"

	# The other modes fix the same, from the data as loaded.
	for mode in --vector-check-only --cdt-check-depth-only; do
		load_data >/dev/null || fail "reload"
		fix_leg "vector fix, $mode" "$mode"
	done

	# The rest needs the server under test to store what it writes.
	if [ -n "$load_image" ]; then
		check_lang
		check_scan_abort
		return
	fi

	run bin/test/gen_vector gencheck -h "$host" -n test ${opts[@]+"${opts[@]}"} 2>"$work/gencheck.err" |
		sed 's/^/  /' || { cat "$work/gencheck.err"; fail "gencheck"; }

	# gencheck leaves one vector in an ordered list, which the fix can't
	# change: it counts as fix failed, the record is written, and with
	# --vector-fix exit code 4 counts it.
	local left=$((unfixable + 1))

	validate --vector-fix --fail-on-vector
	echo "  fix after gencheck: exit $rc, $vector, $records records"
	[ "$rc" = 4 ] || fail "fix after gencheck: exit code $rc, expected 4"
	[ "$vector" = "$valid:$valid:0:$left:0:$left" ] ||
		fail "fix after gencheck: expected $valid:$valid:0:$left:0:$left"
	[ "$records" = $((unfixable_recs + 1)) ] ||
		fail "fix after gencheck: $records records written, expected $((unfixable_recs + 1))"
	[ "$(field vectors.cdt_fix_failed)" = "$left" ] ||
		fail "fix after gencheck: list/map fix failed $(field vectors.cdt_fix_failed), expected $left"

	# A list nested too deep as well: exit code 3 takes precedence over 4 and
	# 5.
	# The vector-only mode reports the same depth.
	run bin/test/gen_vector deep -h "$host" -n test >/dev/null || fail "deep load"
	validate --fail-on-cdt-depth --fail-on-vector --fail-on-invalid-keys
	echo "  depth and vector findings: exit $rc, $depth"
	[ "$rc" = 3 ] || fail "depth and vector findings: exit code $rc, expected 3"
	local full_depth=$depth

	validate --vector-check-only --fail-on-cdt-depth --fail-on-vector
	echo "  vector only, depth and vector findings: exit $rc, $depth"
	[ "$rc" = 3 ] ||
		fail "vector only, depth and vector findings: exit code $rc, expected 3"
	[ "$depth" = "$full_depth" ] ||
		fail "vector only, depth and vector findings: $depth, expected $full_depth"

	check_lang
	check_scan_abort
}

# Option conflicts are caught before connecting.
for other in --cdt-check-depth-only --cdt-fix-ordered-list-unique; do
	rc=0
	run bin/asvalidation -h 127.0.0.1 -n test -o "$work/report.ndjson" -r \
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

[ -n "$abort_checked" ] || fail "the scan abort check didn't run"

if [ "$failures" -ne 0 ]; then
	echo "vector e2e: $failures failure(s)"
	exit 1
fi

echo "vector e2e: all checks passed"
