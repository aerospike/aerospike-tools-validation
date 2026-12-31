#!/usr/bin/env bash
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# End-to-end check of asvalidation's list/map depth reporting.
#
# Starts Aerospike CE 7.2 with file storage, loads lists/maps nested around the
# 64-level limit (plus a few 200,000 levels deep), and checks asvalidation's
# depth counters, deepest level, flagged records, exit code and depth-only mode
# against the classes computed from the stored bytes. Then upgrades the server
# on the same data to 8.0, 8.1 and 8.2.1, checks that each holds the same
# records, and checks again. On 8.2.1 it rewrites every record: 8.2.1
# (SERVER-1776) rejects exactly the records reported as rejected by the server,
# and also those too deep only through empty lists/maps.
#
# First, CE 4.9, 5.7 and 6.4 each load and check their own data: 6.0 and 7.0
# changed the storage format. 5.7 and 6.4 crash (SIGSEGV) storing a list
# nested 200,000 levels deep, so these three get only the lists/maps nested
# around the limit.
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

# test/e2e/aerospike.conf, plus the memory size servers before 7.0 need, for
# 4.9, 5.7 and 6.4.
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
		--fail-on-cdt-depth $mode >"$work/out" 2>"$work/log" || rc=$?

	# On Community Edition servers, the client logs that it can't read their
	# racks.
	local got lenient=

	[[ "$mode" != *--prefer-racks* ]] || lenient=--lenient
	got=$(python3 test/e2e/summary.py "$work/log" $lenient depth.deepest \
		depth.rejected_by_server depth.only_via_empty) || fail "standard error"

	echo "$label ${mode:-(full check)}: exit $rc, depth $got, expected deepest $deepest over $over strict $strict"
	[ "$rc" = 3 ] || { tail -5 "$work/log"; fail "exit code $rc, expected 3"; }
	[ "$got" = "$deepest:$over:$strict" ] || fail "depth summary"
	[ ! -s "$work/out" ] || fail "standard output isn't empty"
	# It can hold user keys and bin data.
	[[ "$(ls -l "$work/report.ndjson")" == -rw-------* ]] ||
		fail "the report is readable by others: $(ls -l "$work/report.ndjson")"

	# The report's findings add up to the summary's counts.
	python3 test/e2e/check_report.py "$work/report.ndjson" --digests \
		--summary "$work/log" | sort >"$work/got.sorted" || fail "report"
	[ -z "$(uniq -d "$work/got.sorted")" ] || fail "a record is reported twice"

	local missing extra
	missing=$(comm -13 "$work/got.sorted" "$work/expected.sorted" | wc -l | tr -d ' ')
	extra=$(comm -23 "$work/got.sorted" "$work/expected.sorted" | wc -l | tr -d ' ')

	echo "  records: $(wc -l <"$work/got.sorted" | tr -d ' ') written, $flagged expected, $missing missing, $extra extra"
	[ "$missing" = 0 ] && [ "$extra" = 0 ] || fail "flagged records differ"
}

# With -o -, standard output holds the report and nothing else, and standard
# error the banner, status lines and the summary: check_stdout version
check_stdout() {
	local rc=0 lines

	run bin/asvalidation -h "$host" -n test -o - >"$work/out" 2>"$work/log" || rc=$?
	lines=$(python3 test/e2e/summary.py "$work/log" records_with_findings) ||
		fail "-o -: standard error"
	echo "$1 -o -: exit $rc, $(wc -l <"$work/out" | tr -d ' ') report lines, $lines in the summary"
	[ "$rc" = 0 ] || fail "-o -: exit code $rc, expected 0"
	[ "$(wc -l <"$work/out" | tr -d ' ')" = "$lines" ] ||
		fail "-o -: standard output isn't the report"
	python3 test/e2e/check_report.py "$work/out" --summary "$work/log" ||
		fail "-o -: report"
}

# On a terminal, standard error shows the banner, a progress bar that ends at
# 100%, and tables with the counts the summary line has for the same data:
# check_terminal version
check_terminal() {
	local json found depth lists maps

	run bin/asvalidation -h "$host" -n test -o "$work/report.ndjson" -r \
		2>"$work/log" || true
	json=$(python3 test/e2e/summary.py "$work/log" records_with_findings \
		depth.rejected_by_server depth.only_via_empty lists.total maps.total) ||
		fail "terminal: standard error"

	python3 test/e2e/on_tty.py $exec_prefix bin/asvalidation -h "$host" -n test \
		-o "$work/report.ndjson" -r >"$work/tty" || true

	found=$(sed -nE 's/^Found ([0-9]+) records? with findings on .*/\1/p' "$work/tty")
	depth=$(sed -nE 's/^Nested deeper than 64 levels: ([0-9]+) rejected by server 8.2\+, ([0-9]+) only via empty lists\/maps.*/\1:\2/p' "$work/tty")
	lists=$(awk '$1 == "Lists" { print $2 }' "$work/tty")
	maps=$(awk '$1 == "Maps" { print $2 }' "$work/tty")
	echo "$1 on a terminal: $found records with findings, depth $depth, $lists lists, $maps maps; summary line $json"
	head -1 "$work/tty" | grep -q '^validation of .* to ' || fail "terminal: no banner"
	grep -q '^Scanning \[.*\] .* (100%) .* rec/s$' "$work/tty" ||
		fail "terminal: the bar doesn't end at 100%"
	[ "$found:$depth:$lists:$maps" = "$json" ] ||
		fail "terminal: the tables differ from the summary line"
}

# -S connects through each node's alternate-access-address. The server here
# has none, so the run stops before it opens the report, with exit code 1 and
# an error naming the setting; 2.4.0 used the standard address instead:
# check_services_alternate version
check_services_alternate() {
	local rc=0 report=$work/alternate.ndjson

	rm -f "$report"
	run bin/asvalidation -h "$host" -S -n test -o "$report" >"$work/log" 2>&1 || rc=$?

	echo "$1 -S without an alternate-access-address: exit $rc"
	[ "$rc" = 1 ] || fail "-S: exit code $rc, expected 1"
	grep -q 'has no alternate-access-address' "$work/log" ||
		fail "-S: no error naming alternate-access-address: $(head -c 300 "$work/log")"
	[ ! -e "$report" ] || fail "-S: the report was created"
}

# A report that can't be created stops the run before it scans: exit code 1,
# the error, and no status or summary lines that a script could read as a
# clean run: check_unwritable_report version
check_unwritable_report() {
	local rc=0 dir=$work/read-only

	# Root ignores the mode.
	if [ "$(id -u)" = 0 ]; then
		echo "$1 a report that can't be created: skipped as root"
		return
	fi

	mkdir -p "$dir"
	chmod 555 "$dir"
	run bin/asvalidation -h "$host" -n test -o "$dir/report.ndjson" \
		>"$work/out" 2>"$work/log" || rc=$?
	chmod 755 "$dir"

	echo "$1 a report that can't be created: exit $rc"
	[ "$rc" = 1 ] || fail "unwritable -o: exit code $rc, expected 1"
	grep -q 'Error while creating output file' "$work/log" ||
		fail "unwritable -o: no error: $(head -c 300 "$work/log")"
	! grep -q '^{' "$work/log" ||
		fail "unwritable -o: status or summary lines: $(grep -m 1 '^{' "$work/log")"
	[ ! -e "$dir/report.ndjson" ] || fail "unwritable -o: the report was created"
}

# The user agents of the server's open connections, decoded, one per line.
user_agents() {
	docker exec "$name" asinfo -v user-agents 2>/dev/null | tr ';' '\n' |
		sed -n 's/^user-agent=\(.*\):count=.*/\1/p' |
		while read -r agent; do
			printf '%s' "$agent" | openssl base64 -d -A
			echo
		done
}

# The server lists asvalidation under its own name and version, with the user
# it logs in as, or "unknown" for none. A user agent has at most 63 bytes, so
# the longest user name is cut there. With "users", for an Enterprise server,
# which takes any user when it has no access control; a Community one takes
# none: check_user_agent version [users]
check_user_agent() {
	local version longest user want n=0 seen=$work/user-agents pids=() rc=0
	local users=("")

	version=$(run bin/asvalidation --version | sed -n 's/^Version //p')
	longest=$(printf 'u%.0s' $(seq 1 63))
	[ "${2:-}" != users ] || users+=(alice "$longest")
	rm -f "$work"/agent-?.log
	: >"$seen"

	# Slow enough that the server, which updates its list once a second, has
	# each connection on it.
	for user in "${users[@]}"; do
		n=$((n + 1))
		run bin/asvalidation -h "$host" -n test -o "$work/agent-$n.ndjson" -r \
			--no-config-file --max-records 500 -L 100 ${user:+-U "$user" -Psecret} \
			>"$work/agent-$n.log" 2>&1 &
		pids+=($!)
	done

	while kill -0 "${pids[@]}" 2>/dev/null; do
		user_agents >>"$seen" || true
		sleep 0.3
	done

	for n in "${!pids[@]}"; do
		wait "${pids[$n]}" || { rc=$?; tail -3 "$work/agent-$((n + 1)).log"; }
	done

	echo "$1 user agents: $(sort -u "$seen" | grep -c ',asvalidation-') of asvalidation's"
	[ "$rc" = 0 ] || fail "user agent: exit code $rc, expected 0"

	for user in "${users[@]}"; do
		want=$(printf '1,asvalidation-%s,%s' "$version" "${user:-unknown}" | head -c 63)
		grep -qxF "$want" "$seen" ||
			fail "user agent: the server didn't list $want, but $(sort -u "$seen" | tr '\n' ' ')"
	done

	! grep -q 'user-agent-set' "$work"/agent-?.log ||
		fail "user agent: refused: $(grep -h -m 1 'user-agent-set' "$work"/agent-?.log | head -1)"
}

check_small_stack() {
	local rc=0

	run sh -c "ulimit -s 1024 && bin/asvalidation -h $host -n test -o $work/report.ndjson -r \
		--fail-on-cdt-depth >$work/log 2>&1" || rc=$?

	echo "$1 with a 1 MiB stack: exit $rc"
	[ "$rc" = 3 ] || fail "exit code $rc with a 1 MiB stack, expected 3"
}

# The scan reads every record however --parallel splits it, and --max-records
# caps the records checked in all, with -X ranges and with -l too:
# check_sampling version
check_sampling() {
	local opts checked rc max lines
	local all=("--max-records 100" "--max-records 5 --parallel 10"
		"--max-records 100 -X 0-2048" "--max-records 100 -X 0-1024,2048-1024")

	check_validation "$1" "--parallel 7"
	# The server's default rack is 0.
	check_validation "$1" "--prefer-racks 0,1"

	# -L caps each server however --parallel splits the scan: here 4 scans at
	# 250 records per second each, so about 3000 records take 3 seconds. Each
	# at 1000 would take 1.
	local start=$SECONDS secs

	run bin/asvalidation -h "$host" -n test -o "$work/report.ndjson" -r \
		-L 1000 --parallel 4 2>"$work/log" || true
	secs=$((SECONDS - start))
	echo "$1 -L 1000 --parallel 4: $(python3 test/e2e/summary.py "$work/log" records_scanned) checked in ${secs}s"
	[ "$secs" -ge 3 ] || fail "-L 1000 --parallel 4: took ${secs}s, so the server returned more than 1000 records a second"
	# About once a second, so a run of 3 seconds has at least 2.
	python3 test/e2e/summary.py "$work/log" --min-status 2 ||
		fail "-L 1000 --parallel 4: status lines"

	# -l takes the node's IP address, and replaces -h.
	[ -n "$network" ] || all+=("--max-records 100 -l $host:3000")

	for opts in "${all[@]}"; do
		local target="-h $host"

		[[ "$opts" != *" -l "* ]] || target=
		rc=0
		run bin/asvalidation $target -n test -o "$work/report.ndjson" -r $opts \
			2>"$work/log" || rc=$?
		checked=$(python3 test/e2e/summary.py "$work/log" records_scanned)
		max=$(echo "$opts" | awk '{ print $2 }')
		lines=$(wc -l <"$work/report.ndjson" | tr -d ' ')
		echo "$1 $opts: exit $rc, ${checked:-?} checked, $lines reported"
		[ "$rc" = 0 ] || { tail -5 "$work/log"; fail "$opts: exit code $rc, expected 0"; }
		[ -n "$checked" ] && [ "$checked" -ge 1 ] && [ "$checked" -le "$max" ] ||
			fail "$opts: ${checked:-?} records checked, expected 1 to $max"
		[ "$lines" -le "${checked:-0}" ] || fail "$opts: more records reported than checked"
		python3 test/e2e/check_report.py "$work/report.ndjson" || fail "$opts: report"
	done
}

# -X scans exactly the partitions asked for: the report holds the flagged
# records in them and no others, each once, and the summary counts every
# record in them as scanned. check_partitions version
check_partitions() {
	local spec opts rc first

	run bin/test/gen_cdt expect -h "$host" -n test \
		--all-digests "$work/all.digests" >/dev/null || { fail "gen_cdt expect"; return; }
	# A digest filter scans the records after it in its partition.
	first=$(head -1 "$work/all.digests" | awk '{ print $1 }' | xxd -r -p | base64)

	for opts in "1000-2000 --parallel 7" "0-1024,2048-1024" "4095 --parallel 7" \
			"0-4096 --parallel 3" "$first"; do
		spec=${opts%% *}
		rc=0
		run bin/asvalidation -h "$host" -n test -o "$work/report.ndjson" -r \
			-X $opts 2>"$work/log" || rc=$?
		echo "$1 -X $opts: exit $rc, $(python3 test/e2e/summary.py "$work/log" records_scanned) checked"
		[ "$rc" = 0 ] || { tail -5 "$work/log"; fail "-X $opts: exit code $rc"; }
		python3 test/e2e/check_report.py "$work/report.ndjson" \
			--summary "$work/log" --partitions "$spec" \
			--all-digests "$work/all.digests" 2>&1 | sed 's/^/  /' ||
			fail "-X $opts: report"
	done
}

# The server's scan and query jobs, as one count: 4.9 lists scans with
# scan-list, 5.7 with scan-show, and 6.0 on with query-show.
n_scans() {
	{ docker exec "$name" asinfo -v 'query-show' 2>/dev/null
	  docker exec "$name" asinfo -v 'scan-show' 2>/dev/null
	  docker exec "$name" asinfo -v 'scan-list' 2>/dev/null; } |
		tr ';' '\n' | grep -c 'trid=' || true
}

# --recheck reads only the reported records, by digest: the same records come
# back flagged, from a file and from standard input, a digest that names no
# record counts as not found, and the server runs no scan. check_recheck version
check_recheck() {
	local n rc=0 before after got

	run bin/asvalidation -h "$host" -n test -o "$work/first.ndjson" -r \
		2>"$work/log" || rc=$?
	n=$(wc -l <"$work/first.ndjson" | tr -d ' ')
	[ "$rc" = 0 ] && [ "$n" -gt 0 ] || fail "--recheck: the first scan exited $rc and reported $n records"
	{ cat "$work/first.ndjson"
	  head -1 "$work/first.ndjson"
	  echo '{"version":1,"namespace":"test","set":"none","digest":"0000000000000000000000000000000000000000"}'
	} >"$work/recheck.in"

	for src in file stdin; do
		before=$(n_scans)
		rc=0

		if [ "$src" = file ]; then
			run bin/asvalidation -h "$host" -n test --recheck "$work/recheck.in" \
				-o "$work/recheck.ndjson" -r --parallel 3 2>"$work/log" || rc=$?
		else
			run bin/asvalidation -h "$host" -n test --recheck - \
				-o "$work/recheck.ndjson" -r <"$work/recheck.in" 2>"$work/log" || rc=$?
		fi

		after=$(n_scans)
		got=$(python3 test/e2e/summary.py "$work/log" records_requested \
			records_not_found records_scanned records_changed)
		echo "$1 --recheck from $src: exit $rc, $got (requested:not found:scanned:changed), $n reported before"
		[ "$rc" = 0 ] || { tail -5 "$work/log"; fail "--recheck from $src: exit code $rc"; }
		[ "$got" = "$((n + 1)):1:$n:0" ] ||
			fail "--recheck from $src: $got, expected $((n + 1)):1:$n:0"
		[ "$before" = "$after" ] || fail "--recheck from $src: the server ran a scan"
		python3 test/e2e/check_report.py "$work/recheck.ndjson" --digests \
			--summary "$work/log" | sort >"$work/recheck.digests" ||
			fail "--recheck from $src: report"
		python3 test/e2e/check_report.py "$work/first.ndjson" --digests | sort |
			cmp -s - "$work/recheck.digests" ||
			fail "--recheck from $src: not the same records"
	done

	# A record named with another set: the server refuses to read it, and the
	# other records are still checked before the run fails. Servers before 6.0
	# refuse the whole batch the record is in.
	python3 - "$work/first.ndjson" "$work/wrong-set.in" <<-'EOF'
		import json, sys
		lines = [json.loads(l) for l in open(sys.argv[1])]
		lines[0]["set"] = "asval-other"
		with open(sys.argv[2], "w") as f:
		    for l in lines:
		        f.write(json.dumps(l, separators=(",", ":")) + "\n")
	EOF
	local wrong not_read first
	wrong=$(head -1 "$work/first.ndjson" | python3 -c 'import json, sys; print(json.load(sys.stdin)["digest"])')
	rc=0
	run bin/asvalidation -h "$host" -n test --recheck "$work/wrong-set.in" \
		-o "$work/recheck.ndjson" -r 2>"$work/log" || rc=$?
	got=$(python3 test/e2e/summary.py --lenient "$work/log" records_scanned)
	read -r not_read first <<<"$(sed -n 's/.*: \([0-9]*\) of [0-9]* records not read; the first, digest \([0-9a-f]*\).*/\1 \2/p' "$work/log")"
	echo "$1 --recheck with a set the record doesn't have: exit $rc, $got checked, ${not_read:-none} not read"
	[ "$rc" = 1 ] || fail "--recheck, another set: exit code $rc, expected 1"

	if [ -z "$not_read" ]; then
		tail -3 "$work/log"
		fail "--recheck, another set: the log doesn't say which records weren't read"
	elif [ "$((got + not_read))" != "$n" ]; then
		fail "--recheck, another set: $got checked and $not_read not read, of $n"
	else
		case $1 in
		4.* | 5.*) ;;
		*)
			[ "$not_read" = 1 ] && [ "$first" = "$wrong" ] ||
				fail "--recheck, another set: $not_read not read, the first $first; expected only $wrong"
			;;
		esac
	fi

	# 1001 or more records at 500 a second take at least 2 seconds.
	local start=$SECONDS secs
	rc=0
	run bin/asvalidation -h "$host" -n test --recheck "$work/recheck.in" \
		-o "$work/recheck.ndjson" -r -L 500 --parallel 3 2>"$work/log" || rc=$?
	secs=$((SECONDS - start))
	echo "$1 --recheck -L 500 --parallel 3: exit $rc in ${secs}s"
	[ "$rc" = 0 ] || fail "--recheck -L 500: exit code $rc"
	[ "$secs" -ge 2 ] || fail "--recheck -L 500: took ${secs}s, so it read more than 500 records a second"

	# An empty report, as from a pipeline that failed before it wrote
	# anything, reads no records, with a warning, and exits 0: a validation
	# report with no findings is empty too.
	rc=0
	run bin/asvalidation -h "$host" -n test --recheck - -o "$work/recheck.ndjson" \
		-r </dev/null 2>"$work/log" || rc=$?
	# --lenient: the warning is an error log line, which scripts skip.
	got=$(python3 test/e2e/summary.py "$work/log" --lenient records_requested \
		records_scanned)
	echo "$1 --recheck of an empty report: exit $rc, $got (requested:scanned)"
	[ "$rc" = 0 ] || { tail -5 "$work/log"; fail "--recheck of an empty report: exit code $rc"; }
	[ "$got" = "0:0" ] || fail "--recheck of an empty report: $got, expected 0:0"
	grep -q 'Warning: standard input names no records' "$work/log" ||
		fail "--recheck of an empty report: no warning"
}

# check version: the full check and the depth-only mode.
check() {
	check_validation "$1" ""
	check_validation "$1" "--cdt-check-depth-only"
}

# Rewrites every record, and checks that the server rejects the records too
# deep for 8.2 and, with rejects-strict, those too deep only through empty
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
start "$image_49" 4.9 linux/amd64 "$conf_57"
load mixed-only
check 4.9
check_sampling 4.9
check_partitions 4.9
check_recheck 4.9

new_volume
start "$image_57" 5.7 linux/amd64 "$conf_57"
load mixed-only
check 5.7
check_sampling 5.7
check_partitions 5.7
check_recheck 5.7
check_stdout 5.7
check_terminal 5.7

new_volume
start "$image_64" 6.4 "" "$conf_57"
load mixed-only
check 6.4
check_sampling 6.4
check_partitions 6.4
check_recheck 6.4

new_volume
start "$image_72" 7.2
load
check 7.2

upgrade "$image_80" 8.0
check 8.0

upgrade "$image_81" 8.1
check 8.1
check_small_stack 8.1
check_sampling 8.1
check_partitions 8.1
check_recheck 8.1
check_user_agent 8.1

upgrade "$image_821" 8.2.1
check 8.2.1
check_rewrite 8.2.1 rejects-strict
check_recheck 8.2.1
check_stdout 8.2.1
check_terminal 8.2.1
check_services_alternate 8.2.1
check_unwritable_report 8.2.1
check_user_agent 8.2.1 users

if [ "$failures" -ne 0 ]; then
	echo "e2e: $failures failure(s)"
	exit 1
fi

echo "e2e: all checks passed"
